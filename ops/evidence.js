import { canonical,digest,hash,instant,record,requireValue } from '../wire/values.js';
import { settings,transaction } from '../market/store.js';
import { manifest,verifyMessage } from '../market/rules.js';
import { readRoute,receiptMatches } from '../forward/permits.js';

function verify(config,packet) {
  record(packet,['message','attempts','receipt'],'投递档案');
  const body=verifyMessage(config,packet.message);
  const id=hash(packet.message);
  requireValue(Array.isArray(packet.attempts)&&packet.attempts.length<=5,'format','投递尝试数量不符');
  let prior=null;
  const routes=[];
  for(const dispatch of packet.attempts) {
    const {route}=readRoute(config,{message:packet.message,dispatch});
    requireValue(route.message===id&&route.attempt===routes.length+1&&
      (!prior||(route.round>prior.round&&route.issued>=prior.until)),'integrity','投递历史不连续');
    routes.push(route);
    prior=route;
  }
  let receipt=null;
  if(packet.receipt!==null) {
    const index=packet.receipt.body?.attempt;
    const dispatch=packet.attempts[index-1];
    requireValue(dispatch,'receipt','回执缺投递原件');
    receipt=receiptMatches(config,packet.receipt,{message:packet.message,dispatch});
  }
  return {digest:id,peer:body.peer,request:body.request,shift:body.shift,lane:body.lane,
    attempts:routes.length,receipt,verified:true};
}

export function verifyEvidence(config,trust,packet) {
  const normalized=manifest(config);
  requireValue(hash(normalized)===trust,'trust','外部登记不符');
  return verify(normalized,packet);
}

export function evidence(db,message) {
  digest(message);
  return transaction(db,()=>{
    const {config}=settings(db);
    const job=db.prepare('SELECT document FROM jobs WHERE digest=?').get(message);
    requireValue(job,'missing','没有此事项');
    const packet={message:JSON.parse(job.document),
      attempts:db.prepare('SELECT dispatch FROM attempts WHERE digest=? ORDER BY attempt').all(message).map(row=>JSON.parse(row.dispatch)),
      receipt:null};
    const receipt=db.prepare('SELECT document FROM receipts WHERE digest=?').get(message);
    if(receipt) packet.receipt=JSON.parse(receipt.document);
    verify(config,packet);
    return packet;
  },true);
}

export function sinkHistory(db,{after=0,limit=50}={}) {
  requireValue(Number.isSafeInteger(after)&&after>=0&&Number.isSafeInteger(limit)&&limit>=1&&limit<=100,
    'format','分页参数不符');
  return transaction(db,()=>{
    const {config}=settings(db);
    const rows=db.prepare('SELECT * FROM delivered WHERE ordinal>? ORDER BY ordinal LIMIT ?').all(after,limit+1);
    const entries=rows.slice(0,limit).map(row=>{
      const message=JSON.parse(row.document);
      const dispatch=JSON.parse(row.dispatch);
      const receipt=JSON.parse(row.receipt);
      const ack=receiptMatches(config,receipt,{message,dispatch});
      requireValue(ack.message===row.digest&&ack.received===row.at,'integrity','接收索引不符');
      return {ordinal:row.ordinal,digest:row.digest,received:row.at,peer:message.body.peer,request:message.body.request,receipt};
    });
    return {entries,next:rows.length>limit?entries.at(-1).ordinal:null};
  },true);
}
