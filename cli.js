import { parseArgs } from 'node:util';
import { mkdirSync,writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { identity } from './wire/auth.js';
import { frame,chunkLimit } from './wire/frames.js';
import { hash,jsonFile,readBounded,requireValue } from './wire/values.js';
import { manifest,issue } from './market/rules.js';
import { bind,connect } from './market/store.js';
import { feed,submit } from './market/admission.js';
import { step } from './forward/schedule.js';
import { deliver,settle } from './forward/delivery.js';
import { attempts,history,jobs,rounds,status } from './ops/status.js';
import { evidence,sinkHistory,verifyEvidence } from './ops/evidence.js';
import { recoverDispatch,pendingReturns,collectReceipts,deliverBatch,reconciliation } from './forward/recovery.js';
import { accounting,laneSummary } from './ops/billing.js';
import { discardStream,streamMetrics,queueByPeer } from './ops/streams.js';
import { estimateAdmission,routeInventory } from './ops/preflight.js';
import { auditGateway,auditSink } from './ops/audit.js';

function newKeys(path) {
  mkdirSync(path,{mode:0o700});
  const keys=identity();
  const privatePath=join(path,'private.json'),publicPath=join(path,'public.json');
  writeFileSync(privatePath,JSON.stringify({privateKey:keys.privateKey}),{mode:0o600,flag:'wx'});
  writeFileSync(publicPath,JSON.stringify({publicKey:keys.publicKey}),{flag:'wx'});
  return {privatePath,publicPath};
}
const commands={
  keygen:[null,['path'],[],a=>newKeys(a.path)],
  trust:[null,['config'],[],a=>({trust:hash(manifest(a.config))})],
  'gateway-bind':['gateway',['config','trust'],[],(a,db)=>bind(db,a.config,a.trust)],
  'sink-bind':['sink',['config','trust'],[],(a,db)=>bind(db,a.config,a.trust)],
  sign:[null,['config','input','key'],[],a=>issue(manifest(a.config),a.input,a.key.privateKey)],
  encode:[null,['input','output'],[],a=>{
    const data=frame(a.input);
    writeFileSync(a.output,data,{flag:'wx'});
    return {bytes:data.length,path:a.output};
  }],
  submit:['gateway',['input','peer','now'],[],(a,db)=>submit(db,a.input,a.peer,a.now)],
  feed:['gateway',['file','stream','peer','now'],['final'],(a,db)=>feed(db,{...a,chunk:readBounded(a.file,chunkLimit),final:a.final==='true'})],
  step:['gateway',['now','duration','key'],[],(a,db)=>step(db,a.now,a.duration,a.key.privateKey)],
  deliver:['sink',['input','now','key'],[],(a,db)=>deliver(db,a.input,a.now,a.key.privateKey)],
  settle:['gateway',['input','now'],[],(a,db)=>settle(db,a.input,a.now)],
  'recover-dispatch':['gateway',['digest','attempt'],[],(a,d)=>recoverDispatch(d,a.digest,a.attempt)],
  'pending-returns':['sink',[],['after','limit'],(a,d)=>pendingReturns(d,a)],
  'collect-receipts':['gateway',['input','now'],[],(a,d)=>collectReceipts(d,a.input,a.now)],
  'deliver-batch':['sink',['input','now','key'],[],(a,d)=>deliverBatch(d,a.input,a.now,a.key.privateKey)],
  reconcile:['gateway',[],['after','limit'],(a,d)=>reconciliation(d,a)],
  'estimate':['gateway',['input','peer','now'],[],(a,d)=>estimateAdmission(d,a.input,a.peer,a.now)],
  'route-inventory':['gateway',['now'],[],(a,d)=>routeInventory(d,a.now)],
  accounting:['gateway',[],['peer','shift'],(a,d)=>accounting(d,a)],
  'lane-summary':['gateway',[],['from','to'],(a,d)=>laneSummary(d,a)],
  'discard-stream':['gateway',['stream','peer','now'],[],(a,d)=>discardStream(d,a.stream,a.peer,a.now)],
  'stream-metrics':['gateway',[],['after','limit'],(a,d)=>streamMetrics(d,a)],
  'queue-by-peer':['gateway',[],[],(a,d)=>queueByPeer(d)],
  status:['gateway',[],[],(a,db)=>status(db)],
  jobs:['gateway',[],['peer','after','limit'],(a,db)=>jobs(db,a)],
  attempts:['gateway',['digest'],[],(a,db)=>attempts(db,a.digest)],
  rounds:['gateway',[],['after','limit'],(a,db)=>rounds(db,a)],
  history:['gateway',[],['after','limit'],(a,db)=>history(db,a)],
  evidence:['gateway',['digest'],[],(a,db)=>evidence(db,a.digest)],
  verify:[null,['config','trust','input'],[],a=>verifyEvidence(a.config,a.trust,a.input)],
  'sink-history':['sink',[],['after','limit'],(a,db)=>sinkHistory(db,a)],
  'gateway-audit':['gateway',[],[],(a,db)=>auditGateway(db)],
  'sink-audit':['sink',[],[],(a,db)=>auditSink(db)]
};
function run(argv) {
  const [action,...args]=argv;
  if(!action||action==='--help') {
    for(const [name,[role,required,optional]] of Object.entries(commands)) {
      console.log([name,...(role?['--db <值>']:[]),...required.map(field=>'--'+field+' <值>'),
        ...optional.map(field=>'[--'+field+' <值>]')].join(' '));
    }
    return;
  }
  requireValue(Object.hasOwn(commands,action),'usage','未知命令');
  const [role,required,optional,handler]=commands[action];
  const must=role?['db',...required]:required;
  const {values}=parseArgs({args,options:Object.fromEntries([...must,...optional].map(key=>[key,{type:'string',multiple:true}]))});
  const a=Object.create(null);
  for(const key of must) requireValue(values[key]?.length===1,'usage','参数缺失或重复 '+key);
  for(const [key,items] of Object.entries(values)) {
    requireValue(items.length===1,'usage','重复参数 '+key);
    const [raw]=items;
    if(['config','input','key'].includes(key)) a[key]=jsonFile(raw);
    else if(['now','duration','after','limit','attempt','from','to'].includes(key)) {
      requireValue(/^\d+$/.test(raw),'usage','整数参数格式错误');
      a[key]=Number(raw);
    } else if(key==='final') {
      requireValue(['true','false'].includes(raw),'usage','final 应为 true 或 false');
      a[key]=raw;
    } else a[key]=raw;
  }
  const db=role?connect(a.db,role):null;
  try {
    const result=handler(a,db);
    console.log(JSON.stringify(result));
    if(action.endsWith('-audit')&&!result.ok) process.exitCode=2;
  } finally {
    db?.close();
  }
}
try {run(process.argv.slice(2));}
catch(error) {
  console.error(JSON.stringify({error:error.code??'failure',message:error.message}));
  process.exitCode=1;
}
