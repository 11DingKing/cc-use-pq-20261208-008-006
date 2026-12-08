import { mkdtempSync,rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { identity } from '../wire/auth.js';
import { hash } from '../wire/values.js';
import { manifest,issue } from '../market/rules.js';
import { bind,connect } from '../market/store.js';
import { submit,feed } from '../market/admission.js';
import { step } from '../forward/schedule.js';
import { deliver,settle } from '../forward/delivery.js';

export function scenario(t,options={}) {
  const root=mkdtempSync(join(tmpdir(),'market-fixture-'));
  const names=['relay','sink','duty','vendor-a','vendor-b','vendor-c'];
  const keys=Object.fromEntries(names.map(name=>[name,identity()]));
  const base={
    market:'demo-market',relayKey:keys.relay.publicKey,sinkKey:keys.sink.publicKey,
    capacity:1600,dutyReserve:500,queueBytes:4800,bufferBytes:8192,
    peers:names.slice(2).map(id=>({id,key:keys[id].publicKey,lane:id==='duty'?'duty':'trader',
      areas:id==='vendor-c'?['south']:['north'],weight:id==='vendor-b'?2:1})),
    shifts:[{id:'morning',opens:1,closes:90},{id:'midday',opens:100,closes:200}]
  };
  const config=manifest({...base,...options});
  const trust=hash(config);
  const files={gateway:join(root,'gateway.sqlite'),sink:join(root,'sink.sqlite')};
  const handles={gateway:connect(files.gateway,'gateway'),sink:connect(files.sink,'sink')};
  for(const db of Object.values(handles)) bind(db,config,trust);
  t.after(()=>{
    handles.gateway.close();
    handles.sink.close();
    rmSync(root,{recursive:true,force:true});
  });
  function instruction(peer='vendor-a',request='request-a',changes={}) {
    const lane=peer==='duty'?'duty':'trader';
    return issue(config,{peer,request,shift:'morning',lane,area:peer==='vendor-c'?'south':'north',
      action:lane==='duty'?'aisle-check':'stall-ready',issued:1,expires:80,note:'demo',...changes},keys[peer].privateKey);
  }
  return {
    root,files,keys,config,trust,instruction,
    get gateway(){return handles.gateway;},get sink(){return handles.sink;},
    reopen(role){
      handles[role].close();
      handles[role]=connect(files[role],role);
      return handles[role];
    },
    submit(value,now=2,peer=value.body.peer){return submit(handles.gateway,value,peer,now);},
    feed(peer,chunk,now=2,options={}){return feed(handles.gateway,{peer,stream:peer,chunk,now,...options});},
    step(now=3,duration=5){return step(handles.gateway,now,duration,keys.relay.privateKey);},
    deliver(bundle,now=4){return deliver(handles.sink,bundle,now,keys.sink.privateKey);},
    settle(receipt,now=4){return settle(handles.gateway,receipt,now);}
  };
}
