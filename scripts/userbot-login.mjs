// One-time login for reading OLD videos (see userbot.ts). Run on your own computer, never on a shared one:
//   TELEGRAM_API_ID=... TELEGRAM_API_HASH=... node scripts/userbot-login.mjs
// API id/hash come from https://my.telegram.org (API development tools). Use the OWNER Telegram account
// (its user id must be in TELEGRAM_OWNER_ID) and make sure it is a member of the chats you want to read.
// It prints one session string. Put it in the server env as TELEGRAM_USERBOT_SESSION. Treat it like a password.
import readline from 'node:readline/promises';
import { stdin, stdout } from 'node:process';
import pkg from 'telegram';
const { TelegramClient, sessions } = pkg;
const apiId = Number(process.env.TELEGRAM_API_ID), apiHash = process.env.TELEGRAM_API_HASH || '';
if (!apiId || !apiHash) { console.error('Set TELEGRAM_API_ID and TELEGRAM_API_HASH first.'); process.exit(1); }
const rl = readline.createInterface({ input: stdin, output: stdout });
const client = new TelegramClient(new sessions.StringSession(''), apiId, apiHash, { connectionRetries: 3 });
await client.start({
  phoneNumber: () => rl.question('Phone number with country code: '),
  phoneCode: () => rl.question('Login code from Telegram: '),
  password: () => rl.question('2-step password (if any, else Enter): '),
  onError: e => console.error('Login error:', e?.message || e),
});
const me = await client.getMe();
console.log(`\nLogged in as ${me.firstName || ''} (Telegram id ${me.id}). This id must be in TELEGRAM_OWNER_ID.\n`);
console.log('TELEGRAM_USERBOT_SESSION=' + client.session.save());
await client.disconnect(); rl.close();
