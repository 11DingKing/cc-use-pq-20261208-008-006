import { id,instant,int,requireValue } from '../wire/values.js';
import { settings,transaction,gatewayClock,log } from '../market/store.js';
import { peerOf } from '../market/rules.js';

export function discardStream(db,name,peer,now) {
  id(name);
  id(peer);
  instant(now);
  return transaction(db,()=>{
    const {config}=settings(db);
    peerOf(config,peer);
    const row=db.prepare('SELECT * FROM streams WHERE name=?').get(name);
    requireValue(!row||row.peer===peer,'identity','仅可结束绑定身份的输入流');
    gatewayClock(db,now);
    if(!row) return {stream:name,replayed:true,discarded:0};
    db.prepare('DELETE FROM streams WHERE name=?').run(name);
    const discarded=row.tail.length;
    log(db,now,'stream-closed',{stream:name,peer,discarded,inputBytes:row.input_bytes});
    return {stream:name,replayed:false,discarded};
  });
}

export function streamMetrics(db,{after=0,limit=50}={}) {
  int(after,0,Number.MAX_SAFE_INTEGER);
  int(limit,1,100);
  return transaction(db,()=>{
    settings(db);
    const rows=db.prepare("SELECT * FROM journal WHERE ordinal>? AND event IN ('chunk','stream-closed') ORDER BY ordinal LIMIT ?")
      .all(after,limit+1);
    const entries=rows.slice(0,limit).map(row=>{
      const detail=JSON.parse(row.detail);
      const outcomes=detail.outcomes??[];
      const failures={};
      let admitted=0,replayed=0;
      for(const item of outcomes) {
        if(item.replayed) replayed++;
        else if(item.state==='queued') admitted++;
        else failures[item.reason]=(failures[item.reason]??0)+1;
      }
      return {ordinal:row.ordinal,at:row.at,stream:detail.stream,peer:detail.peer,event:row.event,
        inputBytes:detail.inputBytes,buffered:detail.buffered??0,discarded:detail.discarded??0,
        admitted,replayed,failures};
    });
    return {entries,next:rows.length>limit?entries.at(-1).ordinal:null};
  },true);
}

export function queueByPeer(db) {
  return transaction(db,()=>{
    const {config}=settings(db);
    const result=[];
    const query=db.prepare(`
      SELECT state,count(*) n,sum(bytes) bytes,min(accepted) oldest
      FROM jobs WHERE peer=? GROUP BY state
    `);
    for(const peer of config.peers) {
      const rows=query.all(peer.id);
      const active=rows.filter(row=>row.state==='queued'||row.state==='inflight');
      result.push({peer:peer.id,lane:peer.lane,weight:peer.weight,
        queued:rows.find(row=>row.state==='queued')?.n??0,
        inflight:rows.find(row=>row.state==='inflight')?.n??0,
        bytes:active.reduce((sum,row)=>sum+row.bytes,0),
        oldest:active.length?Math.min(...active.map(row=>row.oldest)):null,
        terminal:rows.filter(row=>!active.includes(row)).reduce((sum,row)=>sum+row.n,0)});
    }
    return {entries:result};
  },true);
}
