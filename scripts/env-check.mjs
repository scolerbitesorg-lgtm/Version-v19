import { existsSync, readFileSync } from 'node:fs';
if(existsSync('.env')) process.loadEnvFile('.env');
const e=process.env, live=e.PP_PREVIEW!=='1' && e.PP_ENABLE_TELEGRAM==='1';
const missing=['ADMIN_PASSWORD_HASH','ADMIN_SESSION_SECRET','STREAM_HMAC_SECRET'].filter(k=>!e[k]);
if (live) {
  missing.push(...['TELEGRAM_BOT_TOKEN','TELEGRAM_API_ID','TELEGRAM_API_HASH','TELEGRAM_PRIVATE_CHANNEL_ID','TELEGRAM_OWNER_ID'].filter(k=>!e[k]));
  if (!['polling','webhook'].includes(e.TELEGRAM_POLLING_MODE)) missing.push('TELEGRAM_POLLING_MODE');
  if (e.TELEGRAM_POLLING_MODE==='webhook' && !e.TELEGRAM_WEBHOOK_SECRET) missing.push('TELEGRAM_WEBHOOK_SECRET');
}
if(missing.length) { console.error('Required configuration missing: '+[...new Set(missing)].join(', ')); process.exitCode=1; }
else console.log(live?'Config present, Telegram opted in.':'Config present; Telegram disabled.');
