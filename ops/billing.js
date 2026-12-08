import { choice,id,instant,int,requireValue } from '../wire/values.js';
import { settings,transaction } from '../market/store.js';
import { classes,peerOf } from '../market/rules.js';

export function accounting(db,{shift,peer}={}) {
  return transaction(db,()=>{
    const {config}=settings(db);
    if(shift!==undefined) requireValue(config.shifts.some(x=>x.id===shift),'format','没有该场次');
    if(peer!==undefined) peerOf(config,peer);
    const filters=[];
    const args=[];
    if(shift!==undefined) {
      filters.push('j.shift=?');
      args.push(shift);
    }
    if(peer!==undefined) {
      filters.push('j.peer=?');
      args.push(peer);
    }
    const where=filters.length?'WHERE '+filters.join(' AND '):'';
    const items=db.prepare(`
      SELECT j.peer,j.shift,j.state,count(*) items,sum(j.bytes) bytes
      FROM jobs j ${where} GROUP BY j.peer,j.shift,j.state ORDER BY j.peer,j.shift,j.state
    `).all(...args);
    const sends=db.prepare(`
      SELECT j.peer,j.shift,count(*) attempts,sum(j.bytes) wireBytes
      FROM jobs j JOIN attempts a ON a.digest=j.digest ${where}
      GROUP BY j.peer,j.shift ORDER BY j.peer,j.shift
    `).all(...args);
    const accumulated=new Map();
    const slot=row=>{
      const key=row.peer+'|'+row.shift;
      if(!accumulated.has(key)) accumulated.set(key,{peer:row.peer,shift:row.shift,
        accepted:0,acceptedBytes:0,delivered:0,deliveredBytes:0,attempts:0,wireBytes:0,pending:0,terminalWithoutReceipt:0});
      return accumulated.get(key);
    };
    for(const row of items) {
      const result=slot(row);
      result.accepted+=row.items;
      result.acceptedBytes+=row.bytes;
      if(row.state==='delivered') {
        result.delivered+=row.items;
        result.deliveredBytes+=row.bytes;
      } else if(['queued','inflight'].includes(row.state)) {
        result.pending+=row.items;
      } else {
        result.terminalWithoutReceipt+=row.items;
      }
    }
    for(const row of sends) {
      const result=slot(row);
      result.attempts=row.attempts;
      result.wireBytes=row.wireBytes;
    }
    return {market:config.market,entries:[...accumulated.values()]};
  },true);
}

export function laneSummary(db,{from=0,to=365*86400000}={}) {
  instant(from);
  instant(to);
  requireValue(to>=from,'format','时间范围倒序');
  return transaction(db,()=>{
    const {config}=settings(db);
    const output=[];
    const rows=db.prepare('SELECT * FROM rounds WHERE at>=? AND at<=? ORDER BY round').all(from,to);
    for(const lane of classes) {
      const bytes=rows.reduce((sum,row)=>sum+row[lane],0);
      const jobs=db.prepare(`
        SELECT j.digest,j.accepted,j.state,j.settled,min(a.started) first
        FROM jobs j LEFT JOIN attempts a ON j.digest=a.digest
        WHERE j.lane=? AND j.accepted>=? AND j.accepted<=? GROUP BY j.digest
      `).all(lane,from,to);
      const waits=jobs.filter(row=>row.first!==null).map(row=>row.first-row.accepted);
      output.push({lane,rounds:rows.length,bytes,accepted:jobs.length,
        dispatched:waits.length,delivered:jobs.filter(row=>row.state==='delivered').length,
        maxWait:waits.length?Math.max(...waits):null});
    }
    return {market:config.market,from,to,lanes:output};
  },true);
}
