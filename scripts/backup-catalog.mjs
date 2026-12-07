import { DatabaseSync } from 'node:sqlite';
import { existsSync, statSync, chmodSync } from 'node:fs';
import { resolve } from 'node:path';
const [source,output]=process.argv.slice(2);
if(!source||!output) throw new Error('Usage: node scripts/backup-catalog.mjs <source.sqlite> <new-backup.sqlite>');
const src=resolve(source), dst=resolve(output);
if(!existsSync(src)||!statSync(src).isFile()||existsSync(dst)||src===dst) throw new Error('Source must exist and backup must be a new path');
process.umask(0o077);
const db=new DatabaseSync(src,{readOnly:true});
try { db.exec('PRAGMA busy_timeout=5000'); db.prepare('VACUUM INTO ?').run(dst); } finally {db.close();}
chmodSync(dst,0o600);
const copy=new DatabaseSync(dst,{readOnly:true});
try {
  const ok=copy.prepare('PRAGMA integrity_check').get().integrity_check;
  if(ok!=='ok') throw new Error('Backup failed integrity check — do not promote');
  const {n:items}=copy.prepare('SELECT count(*) AS n FROM items').get();
  const {n:visible}=copy.prepare('SELECT count(*) AS n FROM items WHERE hidden=0 AND removed=0').get();
  console.log(JSON.stringify({integrity:'ok',items,visible}));
} finally { copy.close(); }
