import { checkVideo } from './detect.js';
/** Normalize only events delivered by Telegram to a configured reader or manually staged by the owner. */
const EXT = /\.(mp4|mkv|ts|m2ts|mpeg|mpg|m4v|webm|mov|avi|flv|3gp|ogv)$/i;
const GROUP = new Set(['group', 'supergroup', 'channel', 'private']);
const safe = (x: unknown, n: number) => typeof x === 'string' ? x.replace(/[\u0000-\u001f\u007f]+/g, ' ').replace(/\s+/g, ' ').trim().slice(0, n) : '';
const positive = (x: any) => typeof x === 'number' && Number.isSafeInteger(x) && x > 0 ? x : 0;
export type Video = {
  chatId: string; messageId: number; groupId: string; chatTitle: string; title: string; caption: string;
  course: string; subject: string; topic: string; duration: number; size: number; width: number; height: number;
  mime: string; name: string; fileId: string; fileUniqueId: string; edited: boolean; sourceTs: number;
  document: boolean; forwarded: boolean; broken: boolean; transportStream: boolean;
  flags?: string[];
};
export function telegramChatId(x: unknown): string {
  if (typeof x !== 'number' && typeof x !== 'string') return '';
  const s = String(x).trim();
  return /^-?[1-9]\d{0,15}$/.test(s) && Number.isSafeInteger(Number(s)) ? s : '';
}
export function videoFromUpdate(update: any): Video | null {
  const edited = Boolean(update?.edited_message || update?.edited_channel_post);
  const m = update?.edited_message || update?.edited_channel_post || update?.message || update?.channel_post;
  const msgId = positive(m?.message_id); const chatId = telegramChatId(m?.chat?.id);
  if (!chatId || !msgId || !GROUP.has(m?.chat?.type) || m.has_protected_content || m.chat?.has_protected_content) return null;
  const file = m.video || m.document;
  if (!file) return null;  // intentionally excludes animations, video notes and text URLs
  const name = safe(file.file_name, 200);
  const mime = safe(file.mime_type, 100).toLowerCase().split(';')[0];
  if (!m.video && !mime.startsWith('video/') && !EXT.test(name)) return null;
  const fileId = safe(file.file_id, 700), fileUniqueId = safe(file.file_unique_id, 180);
  if (!fileId || !fileUniqueId || !/^[A-Za-z0-9_-]+$/.test(fileId) || !/^[A-Za-z0-9_-]+$/.test(fileUniqueId)) return null;
  const raw: string = typeof m.caption === 'string' ? m.caption.slice(0, 1200) : '';
  const parts: Record<string, string> = {};
  for (const l of raw.split(/\r?\n/)) {
    const meta = /^(course|subject|topic|title)\s*:\s*(.+)$/i.exec(l.trim());
    if (meta) parts[meta[1].toLowerCase()] = safe(meta[2], 140);
  }
  const first = raw.split(/\r?\n/).map(s => safe(s, 140)).find(s => s && !/^(course|subject|topic|title)\s*:/i.test(s) && !/^#\s*\d+(?:[ /]\d+)?$/.test(s));
  const ts = /\.(ts|m2ts)$/i.test(name) || /^(video\/mp2t|application\/mp2t)$/.test(mime);
  const duration = positive(file.duration);
  const out: Video = { chatId, messageId: msgId, groupId: safe(m.media_group_id, 100), chatTitle: safe(m.chat.title, 100),
    title: parts.title || first || safe(name.replace(EXT, '').replace(/_/g, ' '), 140) || `Video ${msgId}`,
    caption: raw.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '').trim(),
    course: parts.course || '', subject: parts.subject || '', topic: parts.topic || '', duration,
    size: positive(file.file_size), width: positive(file.width), height: positive(file.height),
    mime: ts ? 'video/mp2t' : mime.startsWith('video/') ? mime : '', name, fileId, fileUniqueId,
    edited, sourceTs: positive(m.edit_date) || positive(m.date),
    document: !m.video, forwarded: Boolean(m.forward_origin || m.forward_date || m.is_automatic_forward),
    // Documents often lack duration by design. Flag for review, not proof of bad bytes.
    broken: duration === 0, transportStream: ts, flags: [] };
  out.flags = checkVideo(out).flags;
  return out;
}
