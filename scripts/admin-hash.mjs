import { randomBytes, scryptSync } from 'node:crypto';
import { Writable } from 'node:stream';
import { createInterface } from 'node:readline/promises';
if (!process.stdin.isTTY) throw new Error('Use an interactive local terminal');
process.stderr.write('New admin password (characters hidden): ');
const rl=createInterface({input:process.stdin,output:new Writable({write(_b,_enc,cb){cb();}}),terminal:true});
let text;
try { text=await rl.question(''); } finally { rl.close(); process.stderr.write('\n'); }
if (text.length<12) throw new Error('Use at least 12 characters');
const salt=randomBytes(16);
console.log(`scrypt$16384$8$1$${salt.toString('base64')}$${scryptSync(text,salt,32,{N:16384,r:8,p:1,maxmem:64*1024*1024}).toString('base64')}`);
