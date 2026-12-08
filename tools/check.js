import { spawnSync } from 'node:child_process';
import { readdirSync } from 'node:fs';
import { join } from 'node:path';
for(const file of ['cli.js',...['wire','market','forward','ops','tools','test'].flatMap(dir=>
  readdirSync(dir).filter(name=>name.endsWith('.js')).map(name=>join(dir,name)))]) {
  const result=spawnSync(process.execPath,['--check',file],{stdio:'inherit'});
  if(result.error) throw result.error;
  if(result.status!==0) process.exit(result.status??1);
}
