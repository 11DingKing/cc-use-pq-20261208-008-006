import test from 'node:test';
import assert from 'node:assert/strict';
import { frame } from '../wire/frames.js';
import { hash } from '../wire/values.js';
import { signReceipt } from '../forward/permits.js';
import { status,rounds,attempts,jobs } from '../ops/status.js';
import { accounting,laneSummary } from '../ops/billing.js';
import { evidence,verifyEvidence,sinkHistory } from '../ops/evidence.js';
import { auditGateway,auditSink } from '../ops/audit.js';
import { recoverDispatch,reconciliation,deliverBatch,collectReceipts,pendingReturns } from '../forward/recovery.js';
import { scenario } from './scenario.js';
import { runWorkload } from '../tools/workload.js';

test('ordinary traffic cannot consume the duty allowance and peer rotation is durable',t=>{
  const s=scenario(t,{capacity:1500,dutyReserve:500,queueBytes:8000});
  for(let i=0;i<3;i++) {
    s.submit(s.instruction('vendor-a','a-'+i));
    s.submit(s.instruction('vendor-b','b-'+i));
  }
  const guard=s.instruction('duty','guard');
  s.submit(guard);
  const first=s.step(3,5);
  assert.equal(first.duty,frame(guard).length);
  assert.ok(first.trader<=1000);
  assert.ok(first.duty+first.trader<=1500);
  const a=first.bundles.map(item=>s.deliver(item,4));
  for(const item of a) s.settle(item.receipt,4);
  s.reopen('gateway');
  const next=s.step(5,5);
  assert.ok(next.trader<=1000);
  assert.ok(next.bundles.some(row=>row.message.body.peer==='vendor-b'));
  assert.notEqual(first.bundles.at(-1).message.body.request,next.bundles[0].message.body.request);
  assert.equal(rounds(s.gateway).entries.length,2);
  assert.equal(auditGateway(s.gateway).ok,true);
});

test('delivery after issued lease before cutoff records exactly one sink event',t=>{
  const s=scenario(t);
  const envelope=s.instruction();
  const admitted=s.submit(envelope);
  const route=s.step(3,5).bundles[0];
  const first=s.deliver(route,4);
  assert.equal(first.ordinal,1);
  assert.equal(first.replayed,false);
  assert.equal(s.settle(first.receipt,5).state,'delivered');
  assert.equal(s.settle(first.receipt,5).replayed,true);
  assert.deepEqual(s.deliver(route,100),{...first,replayed:true});
  assert.equal(status(s.gateway).occupancy.bytes,0);
  assert.equal(sinkHistory(s.sink).entries.length,1);
  assert.equal(attempts(s.gateway,admitted.digest).entries.length,1);
  const record=evidence(s.gateway,admitted.digest);
  const verified=verifyEvidence(s.config,s.trust,record);
  assert.equal(verified.receipt.message,admitted.digest);
  assert.equal(verified.attempts,1);
});

test('late original receipt can settle after a retry lease without producing another application',t=>{
  const s=scenario(t);
  const job=s.submit(s.instruction());
  const first=s.step(3,5).bundles[0];
  const applied=s.deliver(first,4);
  assert.equal(status(s.gateway).occupancy.trader.items,1);
  s.reopen('gateway');
  s.reopen('sink');
  const second=s.step(9,5).bundles[0];
  assert.equal(second.dispatch.body.attempt,2);
  assert.equal(second.dispatch.body.message,first.dispatch.body.message);
  const duplicate=s.deliver(second,10);
  assert.deepEqual(duplicate.receipt,applied.receipt);
  assert.equal(duplicate.replayed,true);
  assert.equal(s.settle(duplicate.receipt,10).state,'delivered');
  const history=evidence(s.gateway,job.digest);
  assert.deepEqual(history.attempts.map(x=>x.body.attempt),[1,2]);
  assert.equal(verifyEvidence(s.config,s.trust,history).receipt.attempt,1);
  assert.equal(sinkHistory(s.sink).entries.length,1);
  const billed=accounting(s.gateway).entries[0];
  assert.equal(billed.accepted,1);
  assert.equal(billed.delivered,1);
  assert.equal(billed.attempts,2);
  assert.equal(billed.wireBytes,billed.acceptedBytes*2);
  assert.equal(auditGateway(s.gateway).ok,true);
  assert.equal(auditSink(s.sink).ok,true);
});

test('expired lease cannot create a first receipt but already stored proof remains recoverable',t=>{
  const s=scenario(t);
  const a=s.submit(s.instruction('vendor-a','a'));
  const b=s.submit(s.instruction('vendor-b','b'));
  const batch=s.step(3,5).bundles;
  assert.equal(batch.length,2);
  const delivered=s.deliver(batch[0],4);
  assert.throws(()=>s.deliver(batch[1],8),{code:'lease'});
  assert.equal(s.deliver(batch[0],50).replayed,true);
  const retried=s.step(9,5);
  assert.equal(retried.bundles.length,2);
  const pending=reconciliation(s.gateway);
  assert.ok(pending.entries.every(row=>row.nextAction==='await_or_query_sink'));
  const returns=pendingReturns(s.sink);
  assert.equal(returns.entries.length,1);
  assert.deepEqual(returns.entries[0].receipt,delivered.receipt);
  const result=collectReceipts(s.gateway,{receipts:[delivered.receipt]},10);
  assert.equal(result.results[0].state,'delivered');
  assert.equal(reconciliation(s.gateway).entries.find(row=>row.digest===delivered.receipt.body.message).nextAction,'receipt_complete');
  assert.equal(auditGateway(s.gateway).ok,true);
});

test('recovery retains exact signed dispatch even across later retries',t=>{
  const s=scenario(t);
  const item=s.submit(s.instruction());
  const original=s.step(3,2).bundles[0];
  s.step(6,2);
  s.reopen('gateway');
  assert.deepEqual(recoverDispatch(s.gateway,item.digest,1),original);
  const current=recoverDispatch(s.gateway,item.digest,2);
  assert.equal(current.dispatch.body.attempt,2);
  assert.throws(()=>recoverDispatch(s.gateway,item.digest,3),{code:'missing'});
  assert.equal(reconciliation(s.gateway).entries[0].attempt,2);
});

test('receipt authentication is bound to actual route rather than just a known message',t=>{
  const s=scenario(t);
  const item=s.submit(s.instruction());
  const routed=s.step(3,8).bundles[0];
  const ack=s.deliver(routed,4).receipt;
  const unrelated=signReceipt(s.config,{...ack.body,dispatch:'1'.repeat(64)},s.keys.sink.privateKey);
  assert.throws(()=>s.settle(unrelated,5),{code:'receipt'});
  const wrongTime=signReceipt(s.config,{...ack.body,received:11},s.keys.sink.privateKey);
  assert.throws(()=>s.settle(wrongTime,11),{code:'receipt'});
  const changed=structuredClone(ack);
  changed.body.received++;
  assert.throws(()=>s.settle(changed,5),{code:'signature'});
  assert.equal(status(s.gateway).occupancy.trader.items,1);
  assert.equal(s.settle(ack,5).state,'delivered');
  const record=evidence(s.gateway,item.digest);
  assert.throws(()=>verifyEvidence(s.config,'f'.repeat(64),record),{code:'trust'});
  assert.throws(()=>verifyEvidence(s.config,s.trust,{...record,attempts:[]}),{code:'receipt'});
});

test('batch delivery and return reject unrelated material without losing legitimate items',t=>{
  const s=scenario(t);
  const a=s.submit(s.instruction('vendor-a','one'));
  const b=s.submit(s.instruction('vendor-b','two'));
  const pieces=s.step(3,8).bundles;
  const changed=structuredClone(pieces[0]);
  changed.dispatch.body.bytes++;
  const outcome=deliverBatch(s.sink,{bundles:[changed,...pieces]},4,s.keys.sink.privateKey);
  assert.equal(outcome.results[0].reason,'signature');
  assert.ok(outcome.results.slice(1).every(row=>row.receipt));
  const [first,second]=outcome.results.slice(1).map(row=>row.receipt);
  const read=collectReceipts(s.gateway,{receipts:[second,{body:{},signature:'x'},first,first]},5);
  assert.equal(read.results[0].state,'delivered');
  assert.equal(read.results[1].state,'refused');
  assert.equal(read.results[2].state,'delivered');
  assert.equal(read.results[3].replayed,true);
  assert.equal(status(s.gateway).occupancy.bytes,0);
  assert.equal(auditSink(s.sink).ok,true);
});

test('unconfirmed retry limit does not manufacture a completion and a stored late receipt can correct it',t=>{
  const s=scenario(t);
  const item=s.submit(s.instruction());
  let first;
  for(let i=0;i<5;i++){
    const step=s.step(3+i*3,2);
    assert.equal(step.bundles.length,1);
    if(i===0) first=s.deliver(step.bundles[0],4);
  }
  const empty=s.step(18,2);
  assert.equal(empty.bundles.length,0);
  assert.equal(jobs(s.gateway).entries[0].state,'unconfirmed');
  assert.equal(status(s.gateway).occupancy.bytes,0);
  assert.equal(s.settle(first.receipt,19).digest,item.digest);
  assert.equal(jobs(s.gateway).entries[0].state,'delivered');
  assert.equal(auditGateway(s.gateway).ok,true);
});

test('corrupted local accounting is independently detected',t=>{
  const s=scenario(t);
  const item=s.submit(s.instruction());
  const routed=s.step(3).bundles[0];
  const ack=s.deliver(routed).receipt;
  s.settle(ack);
  assert.equal(auditGateway(s.gateway).ok,true);
  assert.equal(auditSink(s.sink).ok,true);
  const stat=laneSummary(s.gateway).lanes.find(row=>row.lane==='trader');
  assert.equal(stat.delivered,1);
  assert.equal(stat.maxWait,1);
  s.gateway.prepare('UPDATE jobs SET bytes=bytes+1 WHERE digest=?').run(item.digest);
  assert.ok(auditGateway(s.gateway).issues.some(row=>row.digest===item.digest));
  assert.ok(auditGateway(s.gateway).issues.some(row=>row.reason==='round_budget'));
  s.sink.prepare('UPDATE delivered SET at=at+1').run();
  assert.equal(auditSink(s.sink).ok,false);
});

test('equal workloads across chunk sizes and delayed receipt conditions show work rather than skipped input',()=>{
  const normal=runWorkload({count:12,chunkSize:4096,returnEvery:1});
  const split=runWorkload({count:12,chunkSize:31,returnEvery:2});
  assert.equal(normal.accepted,12);
  assert.equal(split.accepted,normal.accepted);
  assert.equal(split.received,normal.received);
  assert.equal(normal.allAcceptedReceived,true);
  assert.equal(split.allAcceptedReceived,true);
  assert.ok(split.peakBuffer>normal.peakBuffer);
  assert.ok(split.forwarded>normal.forwarded);
  assert.ok(normal.maxRoundBytes<=normal.capacity&&split.maxRoundBytes<=split.capacity);
  assert.ok(normal.audit&&split.audit);
});
