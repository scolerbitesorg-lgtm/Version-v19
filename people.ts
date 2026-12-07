/**
 * Team roles managed from inside Telegram (private chat with the main bot).
 *   owner   : from TELEGRAM_OWNER_ID (env). Can do everything.
 *   admin   : can add teachers and helpers, see every batch notice, publish/discard.
 *   teacher : registers own batches (courses) and own helpers; gets notices and can publish/discard
 *             only batches that came from own helpers or carry own courses.
 *   helper  : a person who only reads/sends videos. No commands. Reports go to the teacher and the owners.
 * Helper BOTS are reader bots (pp3.ts) linked to a teacher here. Tokens never pass through chat:
 * only the env variable NAME is typed, like in the admin panel.
 */
export type Role = 'owner' | 'admin' | 'teacher' | 'helper';
export interface PeopleDeps {
  db: any;
  owners: () => Set<number>;
  now?: () => number;
  send: (chatId: number, text: string, markup?: any) => Promise<any>;
  answer?: (callbackId: string, text: string) => Promise<any>;
  addReader?: (body: any) => any;
  setAutoPublish?: (on: boolean) => void;
  getAutoPublish?: () => boolean;
  gapReport?: (courses: string[] | null) => string;
  startBackfill?: (chatId: string, actor: number) => Promise<string> | string;
}
const ADDABLE: Record<string, Role[]> = { owner: ['admin', 'teacher', 'helper'], admin: ['teacher', 'helper'], teacher: ['helper'] };
const clean = (s: unknown, n: number) => String(s ?? '').replace(/[\u0000-\u001f\u007f<>]+/g, ' ').replace(/\s+/g, ' ').trim().slice(0, n);
const uid = (x: unknown) => { const n = Number(x); return Number.isSafeInteger(n) && n > 0 ? n : 0; };
const norm = (s: string) => s.toLowerCase().replace(/\s+/g, ' ').trim();

export function createPeople(d: PeopleDeps) {
  const db = d.db, now = d.now || Date.now;
  db.exec(`
    CREATE TABLE IF NOT EXISTS ss_people (user_id INTEGER PRIMARY KEY, role TEXT NOT NULL, name TEXT NOT NULL DEFAULT '',
      teacher_id INTEGER, added_by INTEGER, added_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS ss_teacher_courses (teacher_id INTEGER NOT NULL, course TEXT NOT NULL, key TEXT NOT NULL,
      PRIMARY KEY(teacher_id,key));
    CREATE TABLE IF NOT EXISTS ss_helper_bots (reader_id TEXT PRIMARY KEY, teacher_id INTEGER, anonymous INTEGER NOT NULL DEFAULT 0,
      added_by INTEGER, added_at INTEGER NOT NULL);
  `);
  const cache = new Map<string, any>();
  const q = (sql: string) => { if (!cache.has(sql)) cache.set(sql, db.prepare(sql)); return cache.get(sql); };

  const roleOf = (user: number): Role | null => {
    if (d.owners().has(user)) return 'owner';
    const r = q('SELECT role FROM ss_people WHERE user_id=?').get(user);
    return r ? (r.role as Role) : null;
  };
  const admins = () => q("SELECT user_id FROM ss_people WHERE role='admin'").all().map((r: any) => Number(r.user_id));
  const coursesOf = (teacher: number): string[] => q('SELECT course FROM ss_teacher_courses WHERE teacher_id=? ORDER BY course').all(teacher).map((r: any) => r.course);

  function addPerson(actor: number, target: number, role: Role, name = '') {
    const mine = roleOf(actor);
    if (!mine || !(ADDABLE[mine] || []).includes(role)) throw new Error('You cannot add this role.');
    if (!uid(target) || target === actor) throw new Error('Send a valid Telegram user ID of another person.');
    if (d.owners().has(target)) throw new Error('That person is already an owner.');
    const prev = q('SELECT role,teacher_id FROM ss_people WHERE user_id=?').get(target);
    if (prev && mine === 'teacher' && prev.teacher_id !== actor) throw new Error('That person already works for someone else.');
    if (prev && mine === 'admin' && prev.role === 'admin') throw new Error('That person is already an admin.');
    const teacher = role === 'helper' ? (mine === 'teacher' ? actor : null) : null;
    q(`INSERT INTO ss_people(user_id,role,name,teacher_id,added_by,added_at) VALUES(?,?,?,?,?,?)
       ON CONFLICT(user_id) DO UPDATE SET role=excluded.role,name=CASE WHEN excluded.name<>'' THEN excluded.name ELSE ss_people.name END,
       teacher_id=excluded.teacher_id,added_by=excluded.added_by`).run(target, role, clean(name, 60), teacher, actor, now());
    return { userId: target, role };
  }
  function removePerson(actor: number, target: number) {
    const mine = roleOf(actor), row = q('SELECT role,teacher_id FROM ss_people WHERE user_id=?').get(target);
    if (!row) throw new Error('That person is not in the team.');
    const ok = mine === 'owner' || (mine === 'admin' && row.role !== 'admin') || (mine === 'teacher' && row.role === 'helper' && row.teacher_id === actor);
    if (!ok) throw new Error('You cannot remove this person.');
    q('DELETE FROM ss_people WHERE user_id=?').run(target);
    if (row.role === 'teacher') {
      q('DELETE FROM ss_teacher_courses WHERE teacher_id=?').run(target);
      q('UPDATE ss_helper_bots SET teacher_id=NULL WHERE teacher_id=?').run(target);
      q("UPDATE ss_people SET teacher_id=NULL WHERE teacher_id=?").run(target);
    }
  }
  function registerBatch(actor: number, teacher: number, course: string) {
    const mine = roleOf(actor), c = clean(course, 100);
    if (!c) throw new Error('Write the batch (course) name.');
    if (!(mine === 'owner' || mine === 'admin' || (mine === 'teacher' && teacher === actor))) throw new Error('You cannot register batches for this teacher.');
    if (roleOf(teacher) !== 'teacher' && !d.owners().has(teacher)) throw new Error('That user is not a teacher.');
    const key = norm(c);
    const other = q('SELECT teacher_id FROM ss_teacher_courses WHERE key=?').get(key);
    if (other && other.teacher_id !== teacher) throw new Error('This batch already belongs to another teacher.');
    q('INSERT OR IGNORE INTO ss_teacher_courses(teacher_id,course,key) VALUES(?,?,?)').run(teacher, c, key);
    return c;
  }
  function linkHelperBot(actor: number, readerId: string, anonymous: boolean) {
    const mine = roleOf(actor);
    q('INSERT OR REPLACE INTO ss_helper_bots(reader_id,teacher_id,anonymous,added_by,added_at) VALUES(?,?,?,?,?)')
      .run(readerId, mine === 'teacher' ? actor : null, anonymous ? 1 : 0, actor, now());
  }
  const teacherOfReader = (readerId: string): number | null => q('SELECT teacher_id FROM ss_helper_bots WHERE reader_id=?').get(readerId)?.teacher_id ?? null;
  const teachersOfCourses = (courses: string[]): number[] => {
    const out = new Set<number>();
    for (const c of courses) { const r = q('SELECT teacher_id FROM ss_teacher_courses WHERE key=?').get(norm(c)); if (r) out.add(Number(r.teacher_id)); }
    return [...out];
  };
  /** Everyone besides the owners who should hear about a staged batch: admins, the helper's teacher, the course teachers. */
  function extraTargets(b: any, courses: string[] = []): number[] {
    const t = new Set<number>(admins());
    const own = teacherOfReader(String(b?.reader_id || '')); if (own) t.add(own);
    for (const x of teachersOfCourses(courses)) t.add(x);
    for (const o of d.owners()) t.delete(o);
    return [...t];
  }
  function canAct(user: number, b: any, courses: string[] = []): boolean {
    const r = roleOf(user);
    if (r === 'owner' || r === 'admin') return true;
    if (r !== 'teacher') return false;
    return teacherOfReader(String(b?.reader_id || '')) === user || teachersOfCourses(courses).includes(user);
  }
  function anonymousReader(readerId: string) { return !!q('SELECT anonymous FROM ss_helper_bots WHERE reader_id=?').get(readerId)?.anonymous; }
  function snapshot() {
    return {
      people: q('SELECT user_id AS userId,role,name,teacher_id AS teacherId,added_at AS addedAt FROM ss_people ORDER BY role,user_id').all(),
      courses: q('SELECT teacher_id AS teacherId,course FROM ss_teacher_courses ORDER BY teacher_id,course').all(),
      helperBots: q('SELECT reader_id AS readerId,teacher_id AS teacherId,anonymous FROM ss_helper_bots').all(),
    };
  }

  const roleButtons = (actor: Role, target: number) => ({ inline_keyboard: [
    (ADDABLE[actor] || []).map(r => ({ text: r[0].toUpperCase() + r.slice(1), callback_data: `ppr:r:${target}:${r}` })),
    [{ text: 'Cancel', callback_data: 'ppr:x:0' }] ] });
  const help = (r: Role) => [
    'Team commands:',
    '/team  who is in the team',
    ...(ADDABLE[r] ? ['/add <user id>  (or reply to / forward a message from the person, then send /add). You then pick the role with buttons.'] : []),
    ...(ADDABLE[r] ? ['/remove <user id>'] : []),
    ...(r === 'teacher' ? ['/mybatch <course name>  register your batch', '/helperbot <label> <ENV_NAME> <chat id> [more chat ids] [--anon]  add your helper bot (token stays in server env)'] : []),
    ...(r === 'owner' || r === 'admin' ? ['/batch <teacher id> <course name>', '/helperbot <label> <ENV_NAME> <chat id> [more chat ids] [--anon]'] : []),
    '/gaps  missing and repeated video numbers',
    ...(r === 'owner' || r === 'admin' ? ['/oldvideos <chat id>  read the old videos of a channel or group'] : []),
    ...(r === 'owner' ? ['/autopublish on|off'] : []),
  ].join('\n');

  const targetFrom = (m: any, arg: string): { id: number; name: string } => {
    const a = uid(arg); if (a) return { id: a, name: '' };
    const src = m.reply_to_message;
    const fo = src?.forward_origin?.sender_user || src?.forward_from || m.forward_origin?.sender_user || m.forward_from || src?.from;
    return { id: uid(fo?.id), name: clean([fo?.first_name, fo?.last_name].filter(Boolean).join(' ') || fo?.username, 60) };
  };
  const label = (p: any) => `${p.user_id}${p.name ? ' ' + p.name : ''}`;
  function teamText(user: number) {
    const mine = roleOf(user)!;
    const rows = q('SELECT * FROM ss_people ORDER BY role,user_id').all()
      .filter((p: any) => mine !== 'teacher' ? true : p.teacher_id === user);
    const lines = rows.map((p: any) => `${p.role}: ${label(p)}${p.teacher_id ? ' (teacher ' + p.teacher_id + ')' : ''}`);
    const batches = mine === 'teacher' ? coursesOf(user) : q('SELECT teacher_id,course FROM ss_teacher_courses ORDER BY teacher_id').all().map((r: any) => `${r.course} (teacher ${r.teacher_id})`);
    const bots = q('SELECT * FROM ss_helper_bots').all().filter((b: any) => mine !== 'teacher' || b.teacher_id === user);
    return [`Your role: ${mine}`, lines.length ? lines.join('\n') : 'No people added yet.',
      batches.length ? 'Batches:\n' + batches.join('\n') : 'No batches registered yet.',
      bots.length ? 'Helper bots: ' + bots.length : 'No helper bots yet.'].join('\n\n');
  }

  /** Returns true when the update was a team command/callback (handled here). */
  async function handle(u: any): Promise<boolean> {
    const cb = u?.callback_query;
    if (cb && typeof cb.data === 'string' && cb.data.startsWith('ppr:')) {
      const user = uid(cb.from?.id), chat = uid(cb.message?.chat?.id);
      const mine = roleOf(user);
      const reply = (t: string) => d.answer?.(cb.id, t);
      if (!mine || cb.message?.chat?.type !== 'private' || chat !== user) { await reply('Not allowed'); return true; }
      const m = /^ppr:(r|rm|x):(\d{1,16}):?(admin|teacher|helper)?$/.exec(cb.data);
      if (!m) { await reply('Not allowed'); return true; }
      try {
        if (m[1] === 'x') { await reply('Cancelled'); return true; }
        if (m[1] === 'rm') { removePerson(user, Number(m[2])); await reply('Removed'); return true; }
        const r = addPerson(user, Number(m[2]), m[3] as Role);
        await reply(`Added as ${r.role}`);
        await d.send(user, `Added ${r.userId} as ${r.role}.`);
        d.send(r.userId, `You were added as ${r.role} on this site. Send /help here to see what you can do.`).catch(() => null);
      } catch (e: any) { await reply(clean(e?.message, 150) || 'Failed'); }
      return true;
    }
    const m = u?.message;
    const text = typeof m?.text === 'string' ? m.text : '';
    const cmd = /^\/(team|add|remove|batch|mybatch|helperbot|gaps|oldvideos|autopublish|help)(?:@[A-Za-z0-9_]+)?(?:\s+([\s\S]*))?$/i.exec(text.trim());
    if (!cmd || m?.chat?.type !== 'private') return false;
    const user = uid(m.from?.id);
    const mine = user && Number(m.chat.id) === user ? roleOf(user) : null;
    if (!mine || mine === 'helper') return false;   // strangers and helpers get no answer
    const name = cmd[1].toLowerCase(), arg = (cmd[2] || '').trim();
    const say = (t: string, markup?: any) => d.send(user, t, markup).catch(() => null);
    try {
      if (name === 'help') await say(help(mine));
      else if (name === 'team') await say(teamText(user));
      else if (name === 'add') {
        if (!ADDABLE[mine]) throw new Error('You cannot add people.');
        const t = targetFrom(m, arg.split(/\s+/)[0]);
        if (!t.id) throw new Error('Send /add <user id>, or reply to / forward a message from the person and send /add.');
        await say(`Choose the role for ${t.id}${t.name ? ' (' + t.name + ')' : ''}:`, roleButtons(mine, t.id));
      } else if (name === 'remove') {
        const id = uid(arg.split(/\s+/)[0]); if (!id) throw new Error('Send /remove <user id>.');
        removePerson(user, id); await say('Removed.');
      } else if (name === 'mybatch' || name === 'batch') {
        let teacher = user, course = arg;
        if (name === 'batch') {
          const mm = /^(\d{1,16})\s+([\s\S]+)$/.exec(arg); if (!mm) throw new Error('Send /batch <teacher id> <course name>.');
          teacher = Number(mm[1]); course = mm[2];
        } else if (mine !== 'teacher') throw new Error('Use /batch <teacher id> <course name>.');
        await say(`Batch registered: ${registerBatch(user, teacher, course)}`);
      } else if (name === 'helperbot') {
        if (!d.addReader) throw new Error('Helper bots are not available here.');
        const parts = arg.split(/\s+/).filter(Boolean), anon = parts.includes('--anon');
        const rest = parts.filter(p => p !== '--anon');
        const [lab, env, ...chats] = rest;
        if (!lab || !env || !chats.length) throw new Error('Send /helperbot <label> <ENV_NAME> <chat id> [more chat ids] [--anon]. ENV_NAME looks like TELEGRAM_READER_MATHS_TOKEN. Never type the token here.');
        const view = d.addReader({ label: lab, tokenEnv: env, chatIds: chats, role: 'reader', mode: 'polling' });
        linkHelperBot(user, view.id, anon);
        await say(`Helper bot "${view.label}" added. ${view.configured ? 'Token found on the server.' : 'Set ' + env + ' on the server, then it starts reading.'}`);
      } else if (name === 'gaps') {
        const mineCourses = mine === 'teacher' ? coursesOf(user) : null;
        await say(d.gapReport ? d.gapReport(mineCourses) : 'Gap report is not available.');
      } else if (name === 'oldvideos') {
        if (mine !== 'owner' && mine !== 'admin') throw new Error('Only owner or admin can start this.');
        if (!d.startBackfill) throw new Error('Old video reading is not available here.');
        const chat = arg.split(/\s+/)[0]; if (!/^-?\d{5,16}$/.test(chat)) throw new Error('Send /oldvideos <chat id>.');
        await say(await d.startBackfill(chat, user));
      } else if (name === 'autopublish') {
        if (mine !== 'owner') throw new Error('Only the owner can change this.');
        const v = arg.toLowerCase();
        if (v === 'on' || v === 'off') { d.setAutoPublish?.(v === 'on'); await say(`Auto publish is ${v}.`); }
        else await say(`Auto publish is ${d.getAutoPublish?.() ? 'on' : 'off'}. Send /autopublish on or off.`);
      }
    } catch (e: any) { await say(clean(e?.message, 300) || 'Something went wrong.'); }
    return true;
  }
  return { roleOf, addPerson, removePerson, registerBatch, linkHelperBot, extraTargets, canAct, anonymousReader, snapshot, handle,
    teacherOfReader, coursesOf, teachersOfCourses };
}
