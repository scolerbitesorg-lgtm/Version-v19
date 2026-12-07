import test from 'node:test';
import assert from 'node:assert/strict';
import { videoFromUpdate, telegramChatId } from '../video-ingest.ts';
import { makeResponseCache } from '../response-cache.ts';
const v = {file_id:'file_x',file_unique_id:'unique_x',width:720,height:480,duration:53,file_size:1000};
const msg = {chat:{id:-100700,type:'supergroup',title:'Approved'},message_id:19,from:{id:987,is_bot:true}};
const sample = (key,body)=>videoFromUpdate({[key]:{...msg,...body}});
test('operates on delivered media regardless of sender including a delivered other-bot post',()=>{
  const m=sample('message',{video:v,caption:'Title: First lesson\nCourse: SSC\n#12/50'});
  assert.equal(m.title,'First lesson'); assert.equal(m.course,'SSC'); assert.equal(m.duration,53); assert.equal(m.chatId,'-100700');
});
test('all standard video-document formats; recognizes TS for remux',()=>{
  for (const ext of ['mp4','mkv','ts','m2ts','m4v','webm','mov','avi','flv','mpeg','3gp']) {
    const m=sample('channel_post',{document:{...v,file_name:'Example_Lesson.'+ext,mime_type:'application/octet-stream',duration:undefined}});
    assert.equal(m.title,'Example Lesson'); assert.equal(m.broken,true); assert.equal(m.transportStream,['ts','m2ts'].includes(ext));
  }
  assert.equal(sample('channel_post',{document:{...v,mime_type:'video/mp2t'}}).mime,'video/mp2t');
  assert.equal(sample('channel_post',{document:{...v,mime_type:'video/webm'}}).document,true);
});
test('forward, album, edited caption and captionless fallbacks',()=>{
  const m=sample('edited_channel_post',{video:v,forward_origin:{type:'chat'},media_group_id:'001',edit_date:12,caption:'New title'});
  assert.equal(m.title,'New title'); assert.equal(m.edited,true); assert.equal(m.forwarded,true); assert.equal(m.groupId,'001'); assert.equal(m.sourceTs,12);
  assert.equal(sample('message',{video:v}).title,'Video 19');
});
test('no protected videos, PDFs, text URLs, invalid IDs or unsupported kinds',()=>{
  assert.equal(sample('message',{video:v,has_protected_content:true}),null);
  assert.equal(sample('message',{video:v,chat:{...msg.chat,has_protected_content:true}}),null);
  assert.equal(sample('message',{document:{...v,file_name:'notes.pdf',mime_type:'application/pdf'}}),null);
  assert.equal(sample('message',{text:'https://example.com/video.mp4'}),null);
  assert.equal(sample('message',{video:{...v,file_id:'invalid?token'}}),null);
  assert.equal(telegramChatId('not-a-chat'),'');
  assert.equal(telegramChatId('-100700'),'-100700');
});
test('cache has a bounded size, expires and invalidates immediately',()=>{
  let n=0; const c=makeResponseCache(10,2), get=(k,t)=>c.get(k,()=>++n,t);
  assert.equal(get('a',0),1); assert.equal(get('a',9),1); assert.equal(get('a',10),2);
  assert.equal(get('b',10),3); assert.equal(get('c',10),4); assert.equal(get('a',10),5);
  c.clear(); assert.equal(get('a',11),6);
});
