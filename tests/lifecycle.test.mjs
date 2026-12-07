import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync,rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import compression from 'compression';
import { once } from 'node:events';
import { createHmac } from 'node:crypto';
import { pp2Init, pp2Lecture } from '../pp2.ts';

const media = (id, overrides={}) => ({ update_id:1000+id,channel_post:{message_id:id,chat:{id:-100700,type:'channel',title:'Approved class'},
  from:{id:432,is_bot:true},video:{file_id:`file_${id}`,file_unique_id:`unique_${id}`,duration:180,file_size:12_500_000},
  caption:`An approved lesson ${id}`,date:1,...overrides} });

test('permissioned capture to real catalog HTTP lifecycle, notices, watchdog, dedupe, auth and backup', async t=>{
  const tmp=mkdtempSync(path.join(os.tmpdir(),'rojgar-test-'));
  const relayKey='fixture-relay-key-only-abcdefghijklmnopqrstuvwxyz';
  let now=10_000,polls=[],down=false,seq=200,unknown=false; const calls=[];
  const api = async (token,method,args)=>{
    calls.push({token,method,args});
    if (method==='getMe') { if (down) throw new Error('fixture offline'); return {id:404,is_bot:true}; }
    if (method==='getChatMember') return {status:'administrator'};
    if (method==='getUpdates') {const snapshot = polls; polls=[]; return snapshot;}
    if (method==='sendVideo'||method==='sendDocument') { if(unknown) throw new Error('post outcome ambiguous'); return {message_id:++seq}; }
    return {message_id:++seq};
  };
  const app=express(); app.use(express.json({verify:(req,_res,body)=>{req.rojgarRelayRaw=body;}})); app.use(compression({threshold:1}));
  const gate=(req,res)=> { if(req.get('x-fixture-role')==='owner') return true; res.status(401).json({ok:false});return false; };
  const engine=pp2Init({app,dataPath:n=>path.join(tmp,n),token:()=> 'fixture-main',apiRoot:'https://invalid.example',storageChat:()=>'-100999',
    ownerIds:()=>new Set([12345]), requireAdmin:gate,requireOwner:gate,telegramEnabled:true,adminUrl:'',getMtproto:async()=>null,sim:()=>null,
    autoJobs:false,readerOptions:{now:()=>now,env:{TELEGRAM_READER_CLASS_TOKEN:'fixture-reader',TELEGRAM_READER_RELAY_TOKEN:'fixture-relay-bot',TELEGRAM_READER_RELAY_RELAY_SECRET:relayKey,TELEGRAM_READER_TEAM_TOKEN:'fixture-team-bot'},telegram:api,copySpacingMs:0}},()=>false);
  const sv=app.listen(0,'127.0.0.1'); await once(sv,'listening');
  t.after(()=>{sv.close();rmSync(tmp,{recursive:true,force:true});});
  const base='http://127.0.0.1:'+sv.address().port;
  const owner = {'x-fixture-role':'owner'};
  const get = (...args)=>fetch(base+args[0],{headers:args[1]||{}});
  const post = (p,val)=>fetch(base+p,{method:'POST',headers:{...owner,'content-type':'application/json'},body:JSON.stringify(val)});
  const homePath='/api/v2/home';
  assert.equal((await get('/api/admin/v3/readers')).status,401);
  assert.equal((await get('/api/admin/v3/backup')).status,401);
  const bad = await post('/api/admin/v3/readers',{label:'Bad',tokenEnv:'ADMIN_SESSION_SECRET',chatIds:['-100700']}); assert.equal(bad.status,400);
  const reg = await (await post('/api/admin/v3/readers',{label:'Class',tokenEnv:'TELEGRAM_READER_CLASS_TOKEN',chatIds:['-100700'],heartbeatSeconds:20,staleSeconds:50})).json();
  assert.equal(reg.ok,true); assert.ok(reg.reader.configured); const id=reg.reader.id;
  const initial = await get(homePath,{'accept-encoding':'gzip'}), oldEtag = initial.headers.get('etag');
  assert.equal(initial.headers.get('content-encoding'),'gzip'); assert.equal((await initial.json()).latest.length,0);
  assert.equal((await get(homePath,{'if-none-match':oldEtag})).status,304);
  assert.equal(engine.ingest(id,media(1,{chat:{id:-100800,type:'channel'}})),false);
  polls=[media(1),media(2,{video:{file_id:'file_1',file_unique_id:'unique_1'}}),media(3)];
  await engine.checkAndPoll(id);
  assert.equal(engine.status(id).health,'healthy');
  const view = await (await get('/api/admin/v3/readers',owner)).json();
  assert.equal(view.batches.length,1); const bid=view.batches[0].id, bp='/api/admin/v3/batches/'+bid;
  assert.equal(view.batches[0].itemCount,2); assert.notEqual(JSON.stringify(view).includes('fixture-reader'),true);
  const edit = media(1).channel_post;
  engine.ingest(id,{edited_channel_post:{...edit,caption:'Edited approved title',edit_date:2}});
  assert.equal((await (await get(bp,owner)).json()).items.find(x=>x.messageId===1).title,'Edited approved title');
  assert.equal((await (await get(homePath)).json()).latest.length,0);
  now+=5500; await engine.notices();
  const note=calls.find(x=>x.method==='sendMessage'&&x.token==='fixture-main');
  assert.equal(note.args.chat_id,12345); assert.match(note.args.reply_markup.inline_keyboard[0][0].callback_data,/^pp3:publish:/);
  await engine.mainUpdate({callback_query:{from:{id:87},message:{chat:{type:'private',id:87}},data:`pp3:publish:${bid}`,id:'forbidden'}});
  assert.equal(engine.list(bid).batch.status,'staged');
  await engine.mainUpdate({callback_query:{from:{id:12345},message:{chat:{type:'private',id:12345}},data:`pp3:publish:${bid}`,id:'allowed'}});
  assert.equal(engine.list(bid).batch.status,'publishing');
  await engine.publishQueued(bid);
  assert.equal(engine.list(bid).batch.status,'live');
  const publicHome = await get(homePath,{'if-none-match':oldEtag}); assert.equal(publicHome.status,200);
  const liveTag=publicHome.headers.get('etag'), display=await publicHome.json();
  assert.equal(display.latest.length,2); assert.equal(display.courses.length,1);
  assert.ok(!JSON.stringify(display).includes('-100700')); assert.ok(!JSON.stringify(display).includes('unique_1'));
  const vid=display.latest[0].id, p='/api/v2/i/'+vid; assert.ok(pp2Lecture(vid)); assert.equal((await get(p)).status,200);
  now+=900_000; await engine.checkAndPoll(id);
  assert.equal(engine.status(id).health,'healthy','no new videos is not a failure');
  down=true; await engine.checkAndPoll(id); assert.equal(engine.status(id).health,'degraded');
  assert.equal((await get(homePath,{'if-none-match':liveTag})).status,304);
  now+=51_000; await engine.checkAndPoll(id); assert.equal(engine.status(id).health,'offline');
  assert.equal(engine.list(bid).batch.status,'unlive'); assert.equal(engine.list(bid).items.length,2);
  assert.equal((await (await get(homePath,{'if-none-match':liveTag})).json()).latest.length,0);
  assert.equal((await get(p)).status,404); assert.equal(pp2Lecture(vid),undefined);
  const check=new DatabaseSync(path.join(tmp,'pp2.sqlite'));
  assert.equal(check.prepare('PRAGMA journal_mode').get().journal_mode,'wal');
  assert.equal(check.prepare('SELECT count(*) n FROM items').get().n,2);
  assert.throws(()=>check.prepare('UPDATE items SET hidden=0 WHERE id=?').run(vid),/Relive this batch/); check.close();
  await engine.notices();
  assert.equal((await post(bp,{action:'relive'})).status,409);
  down=false; now+=25_000; await engine.checkAndPoll(id); await engine.notices();
  assert.equal(engine.list(bid).batch.status,'unlive','recovery waits for owner');
  assert.ok(calls.some(x=>x.method==='sendMessage'&&x.args.reply_markup?.inline_keyboard?.[0]?.[0]?.callback_data===`pp3:relive:${bid}`));
  assert.equal((await (await post(bp,{action:'relive'})).json()).batch.status,'live');
  assert.equal((await (await get(homePath)).json()).latest.length,2);
  const backup = await get('/api/admin/v3/backup',owner); assert.match(backup.headers.get('content-disposition'),/attachment/);
  const ba = await backup.json(); assert.equal(ba.items.length,2); assert.equal(ba.batchOwnership.length,2); assert.ok(!JSON.stringify(ba).includes('fixture-reader'));
  assert.equal((await post('/api/admin/v3/readers/'+id,{action:'pause'})).status,200);
  assert.equal((await (await get(homePath)).json()).latest.length,0);
  await post('/api/admin/v3/readers/'+id,{action:'resume'}); await engine.checkAndPoll(id);
  assert.equal((await post(bp,{action:'relive'})).status,200);
  now+=1; const m=media(12); engine.ingest(id,m);
  const second=(await (await get('/api/admin/v3/readers',owner)).json()).batches.find(x=>x.status==='staged');
  unknown=true; engine.action(second.id,'publish'); await engine.publishQueued(second.id);
  assert.equal(engine.list(second.id).batch.status,'staged');
  assert.equal(engine.list(second.id).batch.reason,'copy_outcome_unknown');
  assert.throws(()=>engine.action(second.id,'publish'),/unconfirmed/);
  assert.equal((await (await get(homePath)).json()).latest.length,2);
  assert.equal(engine.ingest(id,media(13,{has_protected_content:true})),false);
  const relay=(await (await post('/api/admin/v3/readers',{label:'Relay',mode:'relay',tokenEnv:'TELEGRAM_READER_RELAY_TOKEN',chatIds:['-100700'],heartbeatSeconds:20,staleSeconds:50})).json()).reader;
  assert.equal(relay.mode,'relay');
  const postRelay=(obj, ts=now, wrong=false)=>{
    const body=JSON.stringify(obj);
    const signature=createHmac('sha256',wrong?'incorrect-test-key':relayKey).update(`${relay.id}.${ts}.${body}`).digest('hex');
    return fetch(base+'/api/v3/reader-events/'+relay.id,{method:'POST',body,headers:{'content-type':'application/json','x-rojgar-timestamp':String(ts),'x-rojgar-signature':signature}});
  };
  assert.equal((await postRelay({update:media(40)},now,true)).status,401);
  assert.equal((await postRelay({heartbeat:true},now-301000)).status,401);
  assert.equal((await (await postRelay({update:media(40)})).json()).accepted,true);
  assert.equal((await (await postRelay({update:media(40)})).json()).duplicate,true);
  await engine.checkAndPoll(relay.id); assert.equal(engine.status(relay.id).health,'healthy');
  assert.equal(calls.some(x=>x.token==='fixture-relay-bot'&&x.method==='getUpdates'),false,'existing receiver keeps its own poller');
  assert.equal((await (await postRelay({update:media(41,{chat:{id:-100701,type:'channel'}})})).json()).accepted,false);
  now+=60_000; await engine.checkAndPoll(relay.id); assert.equal(engine.status(relay.id).health,'offline');
  const team=(await (await post('/api/admin/v3/readers',{label:'Hindi team',role:'team_admin',teamUserId:5252,tokenEnv:'TELEGRAM_READER_TEAM_TOKEN',chatIds:[],heartbeatSeconds:20,staleSeconds:50})).json()).reader;
  assert.equal(team.role,'team_admin'); assert.deepEqual(team.chatIds,['5252']);
  assert.equal(engine.ingest(team.id,{message:{...media(51).channel_post,chat:{id:5252,type:'private'},from:{id:5500}}}),false);
  polls=[{ update_id:1088, message:{...media(51).channel_post,chat:{id:5252,type:'private'},from:{id:5252}} }];
  await engine.checkAndPoll(team.id);
  const teamBatch=(await (await get('/api/admin/v3/readers',owner)).json()).batches.find(b=>b.readerId===team.id);
  assert.equal(teamBatch.status,'staged'); now+=5500; await engine.notices();
  assert.ok(calls.some(x=>x.token==='fixture-team-bot'&&x.method==='sendMessage'&&x.args.chat_id===5252));
  // Same backend, but a team callback can't operate an owner/reader batch or impersonate another member.
  const cb=(uid,b,act,seq)=>({update_id:seq,callback_query:{id:'fixture_cb',from:{id:uid},message:{chat:{id:uid,type:'private'}},data:`pp3:${act}:${b}`}});
  polls=[cb(5252,second.id,'publish',1100),cb(5500,teamBatch.id,'publish',1101)]; await engine.checkAndPoll(team.id);
  assert.equal(engine.list(second.id).batch.status,'staged'); assert.equal(engine.list(teamBatch.id).batch.status,'staged');
  unknown=false;
  polls=[cb(5252,teamBatch.id,'publish',1102)]; await engine.checkAndPoll(team.id); await engine.publishQueued(teamBatch.id);
  assert.equal(engine.list(teamBatch.id).batch.status,'live');
  assert.match(engine.list(teamBatch.id).batch.requestedBy,/team:Hindi team/);
  const ev=(await (await get('/api/admin/v3/activity',owner)).json()).events;
  assert.ok(ev.some(e=>e.type==='published'&&e.batchId===teamBatch.id&&e.actor==='team:Hindi team (5252)'));
  down=true; await engine.checkAndPoll(team.id); now+=60_000; await engine.checkAndPoll(team.id);
  assert.equal(engine.status(team.id).health,'offline');
  assert.equal(engine.list(teamBatch.id).batch.status,'live','reader watchdog does not auto-hide team-admin work');


});
