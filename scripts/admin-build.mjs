import fs from 'node:fs';
if(fs.existsSync('.env')) process.loadEnvFile('.env');
const name = process.env.SITE_NAME || 'Rojgar Bull';
const adminTitle = process.env.ADMIN_TITLE || name+' Admin';
const api = process.env.API_BASE_URL || '';
const siteUrl = process.env.SITE_URL || api || '';
if(siteUrl && !/^https?:\/\//.test(siteUrl)) throw new Error('SITE_URL must be an HTTP(S) origin');
if (api) {
  const u = new URL(api);
  if (u.pathname!=='/' || u.username || u.password || u.search || u.hash || (u.protocol!=='https:' && !['localhost','127.0.0.1'].includes(u.hostname))) throw new Error('API_BASE_URL must be HTTPS origin only');
}
const dir='dist-admin';
fs.mkdirSync(dir,{recursive:true});
fs.cpSync('admin-web/static',dir,{recursive:true});
const config = JSON.stringify({apiBase:api.replace(/\/$/,''),siteName:name,adminTitle,siteUrl}).replace(/</g,'\\u003c');
fs.writeFileSync(dir+'/config.js','window.ROJGAR_ADMIN_CONFIG = '+config+';\n');
