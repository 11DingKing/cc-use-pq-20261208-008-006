import test from 'node:test';
import assert from 'node:assert/strict';
import { frame,decodeChunk,frameLimit,chunkLimit } from '../wire/frames.js';
import { canonical,hash,parseBytes } from '../wire/values.js';
import { seal } from '../wire/auth.js';
import { verifyMessage,manifest } from '../market/rules.js';
import { status } from '../ops/status.js';
import { discardStream,streamMetrics } from '../ops/streams.js';
import { scenario } from './scenario.js';

test('valid frame reconstructs unchanged under every two-part split',t=>{
  const s=scenario(t);
  const input=s.instruction();
  const data=frame(input);
  for(let i=0;i<=data.length;i++) {
    const left=decodeChunk(Buffer.alloc(0),data.subarray(0,i));
    const right=decodeChunk(left.tail,data.subarray(i),true);
    const events=[...left.events,...right.events];
    assert.equal(events.length,1);
    assert.equal(events[0].kind,'frame');
    assert.deepEqual(events[0].value,input);
    assert.equal(events[0].bytes,data.length);
    assert.equal(right.tail.length,0);
  }
});
test('concatenated frames yield each original even across bytewise read boundaries',t=>{
  const s=scenario(t);
  const one=s.instruction('vendor-a','one');
  const two=s.instruction('vendor-a','two');
  const all=Buffer.concat([frame(one),frame(two)]);
  let tail=Buffer.alloc(0);
  const actual=[];
  for(let n=0;n<all.length;n++) {
    const result=decodeChunk(tail,all.subarray(n,n+1),n===all.length-1);
    tail=result.tail;
    actual.push(...result.events);
  }
  assert.deepEqual(actual.map(e=>e.value),[one,two]);
  assert.equal(tail.length,0);
});
test('unrecognized bytes and a short final transport report distinct bounded failures',t=>{
  const s=scenario(t);
  const valid=frame(s.instruction());
  const output=decodeChunk(Buffer.alloc(0),Buffer.concat([Buffer.from('unrelated'),valid,valid.subarray(0,7)]),true);
  assert.deepEqual(output.events.map(e=>e.kind),['noise','frame','truncated']);
  assert.equal(output.events[0].bytes,9);
  assert.deepEqual(output.events[1].value,s.instruction());
  assert.equal(output.events[2].bytes,7);
  assert.equal(output.tail.length,0);
});
test('invalid advertised length is a controlled framing error and a following ordinary frame remains readable',t=>{
  const s=scenario(t);
  const frame1=frame(s.instruction());
  const header=Buffer.from(frame1.subarray(0,8));
  header.writeUInt32BE(frameLimit+1,4);
  const result=decodeChunk(Buffer.alloc(0),Buffer.concat([header,frame1]),true);
  assert.equal(result.events[0].kind,'length');
  assert.deepEqual(result.events.filter(e=>e.kind==='frame').map(e=>e.value),[s.instruction()]);
  assert.throws(()=>decodeChunk(Buffer.alloc(frameLimit+9),Buffer.alloc(1)),{code:'format'});
  assert.throws(()=>decodeChunk(Buffer.alloc(0),Buffer.alloc(chunkLimit+1)),{code:'format'});
});
test('strict UTF8, canonical JSON and duplicate names produce explicit parse errors',()=>{
  assert.throws(()=>parseBytes(Buffer.from([0x22,0xff,0x22]),true),{code:'format'});
  assert.throws(()=>parseBytes(Buffer.from('{"x":1, "x":2}'),false),{code:'format'});
  assert.throws(()=>parseBytes(Buffer.from('{"b":1, "a":2}'),true),{code:'format'});
  assert.deepEqual(parseBytes(Buffer.from('{"b":1, "a":2}'),false),{b:1,a:2});
  assert.equal(canonical({b:1,a:2}),'{"a":2,"b":1}');
  assert.throws(()=>parseBytes(Buffer.from('['.repeat(20)+'0'+']'.repeat(20)),false),{code:'format'});
});
test('a final incomplete JSON body is accounted without changing an accepted original',t=>{
  const s=scenario(t);
  const value=s.instruction();
  const complete=frame(value);
  s.feed('vendor-a',complete,2,{final:true});
  const second=frame(s.instruction('vendor-a','another'));
  const result=s.feed('vendor-a',second.subarray(0,second.length-2),3,{final:true});
  assert.equal(result.outcomes[0].reason,'truncated');
  assert.equal(status(s.gateway).occupancy.trader.items,1);
  assert.equal(status(s.gateway).totalBuffered,0);
  assert.equal(streamMetrics(s.gateway).entries.at(-1).failures.truncated,1);
});
test('input streams retain identity and bytes across independent interleaving and restart',t=>{
  const s=scenario(t);
  const left=frame(s.instruction('vendor-a','one'));
  const right=frame(s.instruction('vendor-b','two'));
  s.feed('vendor-a',left.subarray(0,31),2,{stream:'pipe-a'});
  s.feed('vendor-b',right.subarray(0,25),3,{stream:'pipe-b'});
  assert.equal(status(s.gateway).totalBuffered,56);
  assert.throws(()=>s.feed('vendor-b',right,4,{stream:'pipe-a'}),{code:'identity'});
  s.reopen('gateway');
  const a=s.feed('vendor-a',left.subarray(31),4,{stream:'pipe-a',final:true});
  const b=s.feed('vendor-b',right.subarray(25),5,{stream:'pipe-b',final:true});
  assert.equal(a.outcomes[0].state,'queued');
  assert.equal(b.outcomes[0].state,'queued');
  assert.equal(status(s.gateway).totalBuffered,0);
  assert.equal(status(s.gateway).occupancy.trader.items,2);
});
test('closing a half stream releases its own buffer and leaves others untouched',t=>{
  const s=scenario(t);
  const data=frame(s.instruction());
  s.feed('vendor-a',data.subarray(0,55),2,{stream:'one'});
  s.feed('vendor-b',frame(s.instruction('vendor-b')).subarray(0,16),2,{stream:'two'});
  assert.throws(()=>discardStream(s.gateway,'one','vendor-b',3),{code:'identity'});
  assert.equal(discardStream(s.gateway,'one','vendor-a',3).discarded,55);
  assert.equal(discardStream(s.gateway,'one','vendor-a',3).replayed,true);
  assert.equal(status(s.gateway).totalBuffered,16);
  assert.equal(streamMetrics(s.gateway).entries.at(-1).event,'stream-closed');
});
test('wire signature, transport owner and manifest trust are independently enforced',t=>{
  const s=scenario(t);
  const original=s.instruction();
  const changed=structuredClone(original);
  changed.body.note='changed';
  assert.throws(()=>verifyMessage(s.config,changed),{code:'signature'});
  assert.throws(()=>s.submit(original,2,'vendor-b'),{code:'identity'});
  const wrong=seal('other',original.body,s.keys['vendor-a'].privateKey,s.keys['vendor-a'].publicKey);
  assert.throws(()=>verifyMessage(s.config,wrong),{code:'signature'});
  const duplicate=structuredClone(s.config);
  duplicate.peers[1].key=duplicate.peers[0].key;
  assert.throws(()=>manifest(duplicate),{code:'identity'});
  assert.equal(status(s.gateway).occupancy.bytes,0);
});
