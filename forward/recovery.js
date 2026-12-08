import { canonical,digest,hash,id,int,list,record,requireValue,instant,InputError } from '../wire/values.js';
import { settings,transaction } from '../market/store.js';
import { readRoute,receiptMatches } from './permits.js';
import { deliver,settle } from './delivery.js';

export function recoverDispatch(db,message,attempt) {
  digest(message);
  int(attempt,1,5);
  return transaction(db,()=>{
    const {config}=settings(db);
    const job=db.prepare('SELECT document FROM jobs WHERE digest=?').get(message);
    const row=db.prepare('SELECT dispatch FROM attempts WHERE digest=? AND attempt=?').get(message,attempt);
    requireValue(job&&row,'missing','找不到签署的投递原件');
    const bundle={message:JSON.parse(job.document),dispatch:JSON.parse(row.dispatch)};
    const {route}=readRoute(config,bundle);
    requireValue(route.message===message&&route.attempt===attempt,'integrity','投递索引不符');
    return bundle;
  },true);
}

export function pendingReturns(db,{after=0,limit=50}={}) {
  int(after,0,Number.MAX_SAFE_INTEGER);
  int(limit,1,100);
  return transaction(db,()=>{
    const {config}=settings(db);
    const rows=db.prepare('SELECT * FROM delivered WHERE ordinal>? ORDER BY ordinal LIMIT ?').all(after,limit+1);
    const page=rows.slice(0,limit);
    const entries=page.map(row=>{
      const bundle={dispatch:JSON.parse(row.dispatch),message:JSON.parse(row.document)};
      const receipt=JSON.parse(row.receipt);
      const result=receiptMatches(config,receipt,bundle);
      requireValue(result.message===row.digest&&result.received===row.at,'integrity','接纳回执索引不符');
      return {ordinal:row.ordinal,digest:row.digest,receipt};
    });
    return {entries,next:rows.length>limit?page.at(-1).ordinal:null};
  },true);
}

export function collectReceipts(db,raw,now) {
  record(raw,['receipts']);
  list(raw.receipts,1,100,'返回凭证');
  instant(now);
  const results=[];
  for(const [index,receipt] of raw.receipts.entries()) {
    try {
      results.push({index,...settle(db,receipt,now)});
    } catch(error) {
      if(!(error instanceof InputError)) throw error;
      results.push({index,state:'refused',reason:error.code});
    }
  }
  return {results};
}

export function deliverBatch(db,input,now,key) {
  record(input,['bundles']);
  list(input.bundles,1,100,'需投递文书');
  instant(now);
  const results=[];
  for(const [index,bundle] of input.bundles.entries()) {
    try {
      results.push({index,...deliver(db,bundle,now,key)});
    } catch(error) {
      if(!(error instanceof InputError)) throw error;
      results.push({index,state:'refused',reason:error.code});
    }
  }
  return {results};
}

export function reconciliation(db,{after=0,limit=50}={}) {
  int(after,0,Number.MAX_SAFE_INTEGER);
  int(limit,1,100);
  return transaction(db,()=>{
    const {config}=settings(db);
    const rows=db.prepare(`
      SELECT j.ordinal,j.digest,j.peer,j.request,j.state,j.expires,a.attempt,a.expires AS until,
             a.dispatch,r.document receipt
      FROM jobs j LEFT JOIN attempts a ON a.digest=j.digest AND a.attempt=j.attempt
      LEFT JOIN receipts r ON r.digest=j.digest
      WHERE j.ordinal>? AND j.attempt>0 ORDER BY j.ordinal LIMIT ?
    `).all(after,limit+1);
    const entries=rows.slice(0,limit).map(row=>({
      ordinal:row.ordinal,digest:row.digest,peer:row.peer,request:row.request,
      state:row.state,attempt:row.attempt,until:row.until,
      nextAction:row.state==='delivered'?'receipt_complete':
        row.state==='inflight'?'await_or_query_sink':
        row.state==='queued'?'eligible_for_retry':'query_prior_receipt',
      receipt:row.receipt?JSON.parse(row.receipt):null
    }));
    return {market:config.market,entries,next:rows.length>limit?entries.at(-1).ordinal:null};
  },true);
}
