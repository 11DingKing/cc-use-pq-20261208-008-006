import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { identity } from '../wire/auth.js';
import { frame } from '../wire/frames.js';
import { hash } from '../wire/values.js';
import { manifest, issue } from '../market/rules.js';
import { bind,connect } from '../market/store.js';
import { feed,submit } from '../market/admission.js';
import { step } from '../forward/schedule.js';
import { deliver,settle } from '../forward/delivery.js';
import { status } from '../ops/status.js';
import { accounting } from '../ops/billing.js';
import { auditGateway,auditSink } from '../ops/audit.js';

export function runWorkload({count=8,chunkSize=4096,capacity=2048,queueBytes=8192,returnEvery=1}={}) {
  const root=mkdtempSync(join(tmpdir(),'uplink-load-'));
  const keys=Object.fromEntries(['relay','sink','duty','vendor-a','vendor-b'].map(name=>[name,identity()]));
  const config=manifest({
    market:'market-demo',relayKey:keys.relay.publicKey,sinkKey:keys.sink.publicKey,
    capacity,dutyReserve:512,queueBytes,bufferBytes:8192,
    peers:['duty','vendor-a','vendor-b'].map(id=>({id,key:keys[id].publicKey,
      lane:id==='duty'?'duty':'trader',areas:['north'],weight:1})),
    shifts:[{id:'morning',opens:1,closes:10000}]
  });
  const trust=hash(config);
  const gateway=connect(join(root,'gateway.sqlite'),'gateway');
  const sink=connect(join(root,'sink.sqlite'),'sink');
  try {
    bind(gateway,config,trust);
    bind(sink,config,trust);
    const before=performance.now();
    let bytes=0,accepted=0,refused=0,frames=0,peakBuffer=0,peakQueue=0;
    const expected=[];
    const pending=[];
    let now=2;
    for(let n=0;n<count;n++) {
      const peer= n%4===0?'duty':n%2?'vendor-a':'vendor-b';
      const lane=peer==='duty'?'duty':'trader';
      const input=issue(config,{peer,request:'r-'+n,lane,shift:'morning',area:'north',
        action:lane==='duty'?'cleanup-report':'stall-ready',issued:1,expires:9999,
        note:'x'.repeat(40+n%5*20)},keys[peer].privateKey);
      const encoded=frame(input);
      bytes+=encoded.length;
      for(let start=0;start<encoded.length;start+=chunkSize) {
        const data=encoded.subarray(start,start+chunkSize);
        const result=feed(gateway,{stream:peer,peer,now,chunk:data,final:start+chunkSize>=encoded.length});
        peakBuffer=Math.max(peakBuffer,result.buffered);
        for(const row of result.outcomes) {
          frames++;
          if(row.state==='queued') {
            accepted++;
            expected.push(row.digest);
          } else refused++;
        }
      }
      peakQueue=Math.max(peakQueue,status(gateway).occupancy.bytes);
      now++;
    }
    let forwarded=0,maxRoundBytes=0,rounds=0;
    for(let round=1;round<=count+2;round++) {
      const next=step(gateway,now,5,keys.relay.privateKey);
      rounds++;
      maxRoundBytes=Math.max(maxRoundBytes,next.duty+next.trader);
      for(const bundle of next.bundles) {
        forwarded++;
        const result=deliver(sink,bundle,now+1,keys.sink.privateKey);
        if(round%returnEvery===0) settle(gateway,result.receipt,now+1);
        else pending.push(result.receipt);
      }
      if(round%returnEvery===0) {
        for(const receipt of pending.splice(0)) settle(gateway,receipt,now+1);
      }
      now+=6;
      if(!status(gateway).occupancy.bytes) break;
    }
    // Receipts for the same accepted material can arrive late.
    for(const receipt of pending.splice(0)) settle(gateway,receipt,now);
    const received=sink.prepare('SELECT digest FROM delivered ORDER BY digest').all().map(row=>row.digest);
    const stats=accounting(gateway);
    return {count,chunkSize,capacity,queueBytes,returnEvery,bytes,accepted,refused,frames,peakBuffer,peakQueue,
      forwarded,rounds,maxRoundBytes,received:received.length,
      allAcceptedReceived:JSON.stringify(expected.sort())===JSON.stringify(received),stats,
      elapsedMs:Math.round(performance.now()-before),
      audit:auditGateway(gateway).ok&&auditSink(sink).ok};
  } finally {
    gateway.close();
    sink.close();
    rmSync(root,{recursive:true,force:true});
  }
}

if(process.argv[1]?.endsWith('workload.js')) {
  console.log(JSON.stringify(runWorkload(JSON.parse(process.argv[2]??'{}'))));
}
