import { canonical,hash,requireValue } from '../wire/values.js';
import { frame } from '../wire/frames.js';
import { settings,transaction } from '../market/store.js';
import { permissions,verifyMessage } from '../market/rules.js';
import { readRoute,receiptMatches,retryLimit } from '../forward/permits.js';
import { occupancy } from '../market/admission.js';

function checkJob(db,config,row) {
  const message=JSON.parse(row.document);
  const body=verifyMessage(config,message);
  permissions(config,body,row.accepted);
  requireValue(row.digest===hash(message)&&row.peer===body.peer&&row.request===body.request&&
    row.lane===body.lane&&row.shift===body.shift&&row.area===body.area&&row.expires===body.expires&&
    row.bytes===frame(message).length,'integrity','队列原件和索引不符');
  const attempts=db.prepare('SELECT * FROM attempts WHERE digest=? ORDER BY attempt').all(row.digest);
  let previous=null;
  for(const attempt of attempts) {
    const dispatch=JSON.parse(attempt.dispatch);
    const {route}=readRoute(config,{dispatch,message});
    const round=db.prepare('SELECT at FROM rounds WHERE round=?').get(attempt.round);
    requireValue(round?.at===route.issued&&route.issued>=row.accepted,'integrity','投递不属已记轮次');
    requireValue(route.attempt===attempt.attempt&&route.attempt===(previous?.attempt??0)+1&&
      route.round===attempt.round&&route.issued===attempt.started&&route.until===attempt.expires&&
      (!previous||(route.issued>=previous.expires&&route.round>previous.round)), 'integrity','投递索引和签发不符');
    previous=attempt;
  }
  const receipt=db.prepare('SELECT * FROM receipts WHERE digest=?').get(row.digest);
  requireValue(row.attempt===attempts.length,'integrity','尝试次数和记录不符');
  if(row.state==='delivered') {
    requireValue(receipt&&row.settled===receipt.recorded,'integrity','已经结案却没有确切回执');
    const confirmation=JSON.parse(receipt.document);
    const attempt=attempts[confirmation.body.attempt-1];
    const check=receiptMatches(config,confirmation,{message,dispatch:JSON.parse(attempt.dispatch)});
    requireValue(receipt.recorded>=check.received,'integrity','回执接收时刻不符');
  } else {
    requireValue(!receipt&&row.settled===null,'integrity','未完成队列存在结案值');
  }
  if(row.state==='inflight') {
    requireValue(previous&&row.lease_until===previous.expires,'integrity','在途状态缺有效尝试');
  } else {
    requireValue(row.lease_until===null,'integrity','非在途事项占用许可');
  }
  requireValue(['queued','inflight','delivered','expired','unconfirmed'].includes(row.state),
    'integrity','未知队列状态');
  if(row.state==='unconfirmed') requireValue(row.attempt===retryLimit,'integrity','重试上限尚未使用');
}

export function auditGateway(db) {
  return transaction(db,()=>{
    const {config}=settings(db);
    const issues=[];
    const rows=db.prepare('SELECT * FROM jobs ORDER BY ordinal').all();
    for(const row of rows) {
      try { checkJob(db,config,row); }
      catch(error) { issues.push({digest:row.digest,reason:error.code??'unreadable'}); }
    }
    const usage=occupancy(db);
    if(usage.bytes>config.queueBytes||usage.trader.bytes>config.queueBytes-config.dutyReserve)
      issues.push({reason:'queue_budget'});
    const times=db.prepare('SELECT * FROM rounds ORDER BY round').all();
    const meta=db.prepare('SELECT * FROM meta').get();
    let prior=-1;
    for(const [index,row] of times.entries()) {
      const spent=db.prepare(`SELECT j.lane,sum(j.bytes) bytes FROM attempts a JOIN jobs j USING(digest)
        WHERE a.round=? GROUP BY j.lane`).all(row.round);
      const totals=Object.fromEntries(spent.map(item=>[item.lane,item.bytes]));
      if(row.round!==index+1||row.at<=prior||row.duty!==(totals.duty??0)||row.trader!==(totals.trader??0)||
        row.duty+row.trader>config.capacity||row.trader>config.capacity-config.dutyReserve) {
        issues.push({round:row.round,reason:'round_budget'});
      }
      prior=row.at;
    }
    if(meta.round!==times.length||meta.now<prior) issues.push({reason:'meta'});
    const buffered=db.prepare('SELECT sum(length(tail)) n FROM streams').get().n??0;
    if(buffered>config.bufferBytes) issues.push({reason:'stream_budget'});
    return {ok:issues.length===0,issues};
  },true);
}

export function auditSink(db) {
  return transaction(db,()=>{
    const {config}=settings(db);
    const issues=[];
    let last=0;
    for(const row of db.prepare('SELECT * FROM delivered ORDER BY ordinal').all()) {
      try {
        const bundle={message:JSON.parse(row.document),dispatch:JSON.parse(row.dispatch)};
        const ack=receiptMatches(config,JSON.parse(row.receipt),bundle);
        requireValue(ack.message===row.digest&&ack.received===row.at&&row.at>=last,'integrity','实际接收历史不符');
        last=row.at;
      } catch(error) {
        issues.push({digest:row.digest,reason:error.code??'unreadable'});
      }
    }
    const clock=db.prepare('SELECT at FROM sink_clock').get().at;
    if(clock!==last) issues.push({reason:'clock'});
    return {ok:issues.length===0,issues};
  },true);
}
