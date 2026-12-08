import { digest,id,int,requireValue } from '../wire/values.js';
import { settings,transaction } from '../market/store.js';
import { occupancy } from '../market/admission.js';

export function status(db) {
  return transaction(db,()=>{
    const {config,trust}=settings(db);
    const meta=db.prepare('SELECT now,round FROM meta').get();
    const states=db.prepare('SELECT state,count(*) n,sum(bytes) bytes FROM jobs GROUP BY state ORDER BY state').all();
    const streams=db.prepare('SELECT name,peer,length(tail) buffered,input_bytes AS inputBytes FROM streams ORDER BY name').all();
    return {market:config.market,trust,...meta,occupancy:occupancy(db),states,streams,
      totalBuffered:streams.reduce((sum,s)=>sum+s.buffered,0)};
  },true);
}

export function jobs(db,{peer,after=0,limit=50}={}) {
  int(after,0,Number.MAX_SAFE_INTEGER);
  int(limit,1,100);
  if(peer!==undefined) id(peer);
  return transaction(db,()=>{
    settings(db);
    const sql=`SELECT ordinal,peer,request,digest,lane,shift,area,accepted,expires,bytes,state,attempt,lease_until,settled
      FROM jobs WHERE ordinal>? ${peer!==undefined?'AND peer=?':''} ORDER BY ordinal LIMIT ?`;
    const args=peer!==undefined?[after,peer,limit+1]:[after,limit+1];
    const rows=db.prepare(sql).all(...args);
    const entries=rows.slice(0,limit);
    return {entries,next:rows.length>limit?entries.at(-1).ordinal:null};
  },true);
}

export function attempts(db,message) {
  digest(message);
  return transaction(db,()=>{
    settings(db);
    const job=db.prepare('SELECT state,digest FROM jobs WHERE digest=?').get(message);
    requireValue(job,'missing','无此事项');
    const rows=db.prepare('SELECT * FROM attempts WHERE digest=? ORDER BY attempt').all(message);
    return {...job,entries:rows.map(row=>({...row,dispatch:JSON.parse(row.dispatch)}))};
  },true);
}

export function history(db,{after=0,limit=50}={}) {
  int(after,0,Number.MAX_SAFE_INTEGER);
  int(limit,1,100);
  return transaction(db,()=>{
    settings(db);
    const rows=db.prepare('SELECT * FROM journal WHERE ordinal>? ORDER BY ordinal LIMIT ?').all(after,limit+1);
    const entries=rows.slice(0,limit).map(row=>({...row,detail:JSON.parse(row.detail)}));
    return {entries,next:rows.length>limit?entries.at(-1).ordinal:null};
  },true);
}

export function rounds(db,{after=0,limit=50}={}) {
  int(after,0,Number.MAX_SAFE_INTEGER);
  int(limit,1,100);
  return transaction(db,()=>{
    const {config}=settings(db);
    const rows=db.prepare('SELECT * FROM rounds WHERE round>? ORDER BY round LIMIT ?').all(after,limit+1);
    const page=rows.slice(0,limit);
    const entries=page.map(row=>({...row,used:row.duty+row.trader,unused:config.capacity-row.duty-row.trader}));
    return {entries,next:rows.length>limit?page.at(-1).round:null};
  },true);
}
