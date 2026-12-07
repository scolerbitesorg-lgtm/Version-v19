import { createHmac } from 'node:crypto';
/** Call only from your existing bot's receiver for updates it is authorized to process. */
export function makeReaderRelay({ origin, readerId, secret }) {
  const url = new URL(origin);
  if(url.protocol !== 'https:' || url.username || url.password || url.pathname !== '/' || url.search || url.hash) throw new Error('Use your HTTPS API origin');
  if(!/^[A-Za-z0-9_-]{16}$/.test(readerId) || typeof secret!=='string' || secret.length<32) throw new Error('Missing reader ID or relay secret');
  async function send(payload) {
    const raw=JSON.stringify(payload), time=String(Date.now());
    const sign=createHmac('sha256',secret).update(`${readerId}.${time}.${raw}`).digest('hex');
    const res=await fetch(new URL('/api/v3/reader-events/'+readerId,url),{method:'POST',body:raw,redirect:'error',
      signal:AbortSignal.timeout(8000),headers:{'content-type':'application/json','x-rojgar-timestamp':time,'x-rojgar-signature':sign}});
    if(!res.ok) throw new Error('Reader delivery refused ('+res.status+')');
    return res.json();
  }
  return { signedUpdate:update=>send({update}), heartbeat:()=>send({heartbeat:true}) };
}
