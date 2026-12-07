import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync,rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import { once } from 'node:events';
import { pp2Init } from '../pp2.ts';
import { checkVideo, findGaps } from '../detect.ts';
import { videoFromUpdate } from '../video-ingest.ts';
import { createPeople } from '../people.ts';
import { createUserbot, NEEDS_TEXT } from '../userbot.ts';

const post=(id,caption,extra={})=>({update_id:5000+id,channel_post:{message_id:id,chat:{id:-100700,type:'channel',title:'COBRA source'},
  video:{file_id:`f_${id}`,file_unique_id:`u_${id}`,duration:600,file_size:90_000_000,width:1280,height:720},caption,date:1,...extra}});

test('point 7: detection flags and number gaps (total never needed)',()=>{
  const ok=checkVideo({duration:600,size:90e6,width:1280,height:720,mime:'video/mp4',document:false,transportStream:false,forwarded:false});
  assert.deepEqual(ok,{flags:[],review:false});
  assert.ok(checkVideo({duration:0,size:5e6,width:0,height:0,mime:'',document:false,transportStream:false,forwarded:false}).review);
  assert.ok(checkVideo({duration:3600,size:200_000,width:640,height:360,mime:'video/mp4',document:false,transportStream:false,forwarded:false}).flags.includes('low_bitrate'));
  assert.ok(checkVideo({duration:60,size:5e6,width:0,height:0,mime:'video/mp2t',document:true,transportStream:true,forwarded:true}).flags.includes('needs_remux'));
  assert.equal(findGaps([1]),null);
  const g=findGaps([1,2,4,4,7,null,undefined]);
  assert.deepEqual(g.missing,[3,5,6]); assert.deepEqual(g.duplicates,[4]); assert.equal(g.first,1); assert.equal(g.last,7);
  const v=videoFromUpdate(post(1,'Course: COBRA batch (CRPF 2026)\nSubject: Current Affairs (Adarsh sir)\nTopic: Weekly Revision\nTitle: 27-02 May Weekly Current Affairs 2026\n#001/509'));
  assert.equal(v.course,'COBRA batch (CRPF 2026)'); assert.equal(v.title,'27-02 May Weekly Current Affairs 2026'); assert.deepEqual(v.flags,[]);
});

test('points 4 and 6: roles from Telegram chat, teachers, helpers, routing',async()=>{
  const db=new DatabaseSync(':memory:'); const sent=[]; const answers=[]; let ap=false;
  const readers=[];
  const people=createPeople({db,owners:()=>new Set([1]),send:async(c,t,m)=>{sent.push({c,t,m});return {ok:true};},answer:async(id,t)=>{answers.push([id,t]);},
    addReader:b=>{const v={id:'r'+(readers.length+1),label:b.label,configured:false};readers.push({b,v});return v;},
    setAutoPublish:v=>{ap=v;},getAutoPublish:()=>ap,gapReport:c=>'gaps:'+JSON.stringify(c),startBackfill:(c,a)=>`old ${c} ${a}`});
  const msg=(from,text,extra={})=>({message:{from:{id:from},chat:{id:from,type:'private'},text,...extra}});
  const cbq=(from,data)=>({callback_query:{id:'cb',from:{id:from},message:{chat:{id:from,type:'private'}},data}});
  assert.equal(await people.handle(msg(99,'/team')),false,'strangers get nothing');
  assert.equal(await people.handle(msg(1,'/add 10')),true);
  assert.equal(sent.at(-1).m.inline_keyboard[0].length,3,'owner sees admin, teacher, helper');
  await people.handle(cbq(1,'ppr:r:10:admin')); assert.equal(people.roleOf(10),'admin');
  await people.handle(cbq(1,'ppr:r:20:teacher')); assert.equal(people.roleOf(20),'teacher');
  await people.handle(cbq(77,'ppr:r:30:helper')); assert.equal(people.roleOf(30),null,'non-members cannot add');
  await people.handle(cbq(10,'ppr:r:11:admin')); assert.equal(people.roleOf(11),null,'admin cannot add admin');
  await people.handle(msg(1,'/add',{reply_to_message:{forward_origin:{sender_user:{id:21,first_name:'Neha'}}}}));
  assert.match(sent.at(-1).t,/21/);
  await people.handle(cbq(20,'ppr:r:30:helper')); assert.equal(people.roleOf(30),'helper');
  await people.handle(msg(20,'/mybatch COBRA batch (CRPF 2026)'));
  assert.deepEqual(people.coursesOf(20),['COBRA batch (CRPF 2026)']);
  await people.handle(msg(1,'/batch 21 cobra BATCH (crpf 2026)')); assert.match(sent.at(-1).t,/not a teacher|already belongs/);
  await people.handle(msg(20,'/helperbot Maths TELEGRAM_READER_MATHS_TOKEN -100700 --anon'));
  assert.equal(readers[0].b.tokenEnv,'TELEGRAM_READER_MATHS_TOKEN'); assert.equal(people.teacherOfReader('r1'),20); assert.equal(people.anonymousReader('r1'),true);
  assert.equal(people.extraTargets({reader_id:'r1'},[]).sort().join(),'10,20');
  assert.equal(people.extraTargets({reader_id:'other'},['cobra batch (crpf 2026)']).sort().join(),'10,20');
  assert.equal(people.canAct(20,{reader_id:'r1'},[]),true); assert.equal(people.canAct(20,{reader_id:'zz'},['Other']),false);
  assert.equal(people.canAct(30,{reader_id:'r1'},[]),false,'helpers cannot publish'); assert.equal(people.canAct(10,{reader_id:'zz'},[]),true);
  await people.handle(msg(20,'/oldvideos -100700')); assert.match(sent.at(-1).t,/Only owner or admin/);
  await people.handle(msg(10,'/oldvideos -100700')); assert.equal(sent.at(-1).t,'old -100700 10');
  await people.handle(msg(20,'/autopublish on')); assert.equal(ap,false); await people.handle(msg(1,'/autopublish on')); assert.equal(ap,true);
  await people.handle(msg(20,'/gaps')); assert.equal(sent.at(-1).t,'gaps:["COBRA batch (CRPF 2026)"]');
  await people.handle(msg(30,'/team')); assert.equal(await people.handle(msg(30,'/team')),false,'helpers have no commands');
  assert.throws(()=>people.removePerson(20,10)); people.removePerson(20,30); assert.equal(people.roleOf(30),null);
  people.removePerson(1,20); assert.equal(people.teacherOfReader('r1'),null); assert.deepEqual(people.coursesOf(20),[]);
});

test('point 5: userbot reads old videos oldest first, forwards only videos, resumes, respects limits',async()=>{
  const db=new DatabaseSync(':memory:'); const fw=[]; const notes=[]; let flood=true;
  const vid=id=>({id,video:{}}), txt=id=>({id,message:'hi'}), nofw=id=>({id,video:{},noforwards:true});
  const msgs=[txt(1),vid(2),vid(3),txt(4),nofw(5),vid(6),{id:7,document:{mimeType:'video/x-matroska',attributes:[]}},{id:8,document:{mimeType:'application/pdf',attributes:[]}},vid(9)];
  const client={ async *iterMessages(peer,o){let n=0;for(const m of msgs){if(m.id<=o.minId)continue;if(n++>=o.limit)return;yield m;}},
    async forwardMessages(to,o){ if(flood&&o.messages.includes(6)){flood=false;const e=new Error('flood');e.seconds=1;throw e;} fw.push({to,ids:o.messages});} };
  assert.match(createUserbot({db,env:{},botUsername:async()=>'b'}).start('-100700',1),/TELEGRAM_USERBOT_SESSION/);
  assert.ok(NEEDS_TEXT.includes('userbot-login'));
  let t=1000;
  const ub=createUserbot({db,env:{},now:()=>t,makeClient:async()=>client,botUsername:async()=>'studybot',notify:async x=>{notes.push(x);},batchSize:2,pageSize:4,pauseMs:0});
  assert.match(ub.start('-100700',1),/^Started/); assert.match(ub.start('-100700',1),/Already reading/);
  await ub.tick(); // msgs 1-4: forwards 2,3
  assert.deepEqual(fw.map(x=>x.ids),[[2,3]]); assert.equal(fw[0].to,'studybot'); assert.equal(ub.status('-100700').last_id,4);
  await ub.tick(); // msgs 5-8: flood wait on [6,7]
  assert.equal(ub.status('-100700').state,'queued'); assert.equal(await ub.tick(),false,'waits out the flood delay');
  t+=10_000; await ub.tick(); await ub.tick();
  assert.deepEqual(fw.flatMap(x=>x.ids),[2,3,6,7,9]); assert.equal(ub.status('-100700').state,'done');
  assert.equal(notes.length,1); assert.match(notes[0],/sent 5 videos/);
  assert.equal(db.prepare('SELECT count(*) n FROM ss_backfill').get().n,1);
});

test('points 1,2,4: helper bot caption publishes by itself, creates batch/subject/topic once, number ignored, teacher routed',async()=>{
  const tmp=mkdtempSync(path.join(os.tmpdir(),'ss-test-')); let now=10_000; const calls=[]; let polls=[],seq=900;
  const api=async(token,method,args)=>{calls.push({token,method,args});
    if(method==='getMe')return {id:404,is_bot:true}; if(method==='getChatMember')return {status:'administrator'};
    if(method==='getUpdates'){const s=polls;polls=[];return s;} return {message_id:++seq};};
  const app=express(); app.use(express.json()); const allow=()=>true;
  const engine=pp2Init({app,dataPath:n=>path.join(tmp,n),token:()=> 'fixture-main',apiRoot:'https://invalid.example',storageChat:()=>'-100999',
    ownerIds:()=>new Set([1]),requireAdmin:(q,r)=>allow(q,r),requireOwner:(q,r)=>allow(q,r),telegramEnabled:true,adminUrl:'',getMtproto:async()=>null,sim:()=>null,
    autoJobs:false,readerOptions:{now:()=>now,env:{AUTO_PUBLISH:'1',TELEGRAM_READER_HELPER_TOKEN:'fixture-helper-bot'},telegram:api,copySpacingMs:0}},()=>false);
  const sv=app.listen(0,'127.0.0.1'); await once(sv,'listening');
  const base='http://127.0.0.1:'+sv.address().port;
  const j=async(p,b)=>(await fetch(base+p,b?{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(b)}:{})).json();
  try{
    // owner makes a teacher and the teacher registers a helper bot, all through Telegram updates
    await engine.mainUpdate({callback_query:{id:'a',from:{id:1},message:{chat:{id:1,type:'private'}},data:'ppr:r:50:teacher'}});
    const db=new DatabaseSync(path.join(tmp,'pp2.sqlite'));
    assert.equal(db.prepare('SELECT role FROM ss_people WHERE user_id=50').get().role,'teacher');
    await engine.mainUpdate({message:{from:{id:50},chat:{id:50,type:'private'},text:'/mybatch COBRA batch (CRPF 2026)'}});
    await engine.mainUpdate({message:{from:{id:50},chat:{id:50,type:'private'},text:'/helperbot Helper TELEGRAM_READER_HELPER_TOKEN -100700'}});
    const readers=(await j('/api/admin/v3/readers')).readers; const rid=readers.find(r=>r.label==='Helper').id;
    assert.equal(db.prepare('SELECT teacher_id FROM ss_helper_bots WHERE reader_id=?').get(rid).teacher_id,50);
    const cap=n=>`Course: COBRA batch (CRPF 2026)\nSubject: Current Affairs (Adarsh sir)\nTopic: Weekly Revision\nTitle: Lesson ${n}\n#00${n}/${n===1?509:512}`;
    polls=[post(1,cap(1)),post(2,cap(2))]; await engine.checkAndPoll(rid);
    now+=5500; await engine.notices();   // notice + auto publish queued
    assert.ok(calls.some(c=>c.method==='sendMessage'&&c.args.chat_id===50),'teacher is told');
    const bid=(await j('/api/admin/v3/readers')).batches.find(b=>b.readerId===rid).id;
    assert.equal(engine.list(bid).batch.status,'publishing'); assert.match(engine.list(bid).batch.requestedBy||'',/^auto:Helper/);
    await engine.publishQueued(bid); assert.equal(engine.list(bid).batch.status,'live');
    polls=[post(3,cap(3).replace('#003/512','#003/963'))]; await engine.checkAndPoll(rid); now+=5500; await engine.notices();
    for(const b of (await j('/api/admin/v3/readers')).batches) if(b.status==='publishing') await engine.publishQueued(b.id);
    const home=await (await fetch(base+'/api/v2/home')).json();
    assert.equal(home.courses.length,1); assert.equal(home.courses[0].name,'COBRA batch (CRPF 2026)');
    const nodes=db.prepare('SELECT kind,name FROM nodes ORDER BY kind,name').all().map(n=>`${n.kind}:${n.name}`);
    assert.deepEqual(nodes,['course:COBRA batch (CRPF 2026)','folder:Weekly Revision','subject:Current Affairs (Adarsh sir)']);
    assert.equal(db.prepare('SELECT count(*) n FROM items WHERE removed=0').get().n,3);
    const titles=db.prepare('SELECT title,seq FROM items ORDER BY seq').all();
    assert.deepEqual(titles.map(t=>t.title),['Lesson 1','Lesson 2','Lesson 3']); assert.ok(!titles.some(t=>/#|\/\d/.test(t.title)));
    const gaps=(await j('/api/admin/v3/gaps')).gaps; assert.equal(gaps.length,1); assert.deepEqual(gaps[0].missing,[]);
    db.close();
  } finally { sv.close(); rmSync(tmp,{recursive:true,force:true}); }
});
