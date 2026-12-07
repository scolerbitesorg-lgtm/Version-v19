// Per-node egress counters: bytes streamed vs downloaded per day (IST), persisted to a small json file.
// Counts bytes written to the client socket per response, sampled every 5 s so long streams show up while they run.
import * as fs from 'fs';

type Day = { s: number; d: number }; // streamed / downloaded bytes
let file = '';
let days: Record<string, Day> = {};
let dirty = false;
const IST_MS = 5.5 * 3600_000;
export const egressDay = (t = Date.now()) => new Date(t + IST_MS).toISOString().slice(0, 10);

export function egressInit(path: string) {
  file = path;
  try { days = JSON.parse(fs.readFileSync(path, 'utf-8')) || {}; } catch { days = {}; }
  const keep = egressDay(Date.now() - 40 * 86400_000);
  for (const k of Object.keys(days)) if (k < keep) delete days[k];
  setInterval(egressFlush, 30_000).unref?.();
  for (const sig of ['SIGTERM', 'SIGINT', 'exit'] as const) process.once(sig as any, egressFlush);
}
export function egressFlush() {
  if (!dirty || !file) return;
  try { fs.writeFileSync(file, JSON.stringify(days)); dirty = false; } catch { /* best effort */ }
}
export function egressAdd(kind: 's' | 'd', n: number) {
  if (!(n > 0)) return;
  const k = egressDay();
  const e = (days[k] ||= { s: 0, d: 0 });
  e[kind] += n; dirty = true;
}
/** Count the bytes a response writes to its socket (kind decided at the end: download flag lives in res.locals.dlName). */
export function egressTrack(res: any) {
  const sock = res.socket;
  if (!sock) return;
  let last = Number(sock.bytesWritten) || 0;
  const kind = () => (res.locals?.dlName ? 'd' : 's') as 's' | 'd';
  const tick = () => { const now = Number(sock.bytesWritten) || 0; if (now > last) { egressAdd(kind(), now - last); last = now; } };
  const iv = setInterval(tick, 5000); iv.unref?.();
  let done = false;
  const fin = () => { if (done) return; done = true; clearInterval(iv); tick(); };
  res.on('finish', fin); res.on('close', fin);
}
const MB = 1024 * 1024;
export function egressSummary() {
  const today = egressDay();
  const t = days[today] || { s: 0, d: 0 };
  const month = today.slice(0, 7);
  let m = 0;
  for (const [k, v] of Object.entries(days)) if (k.startsWith(month)) m += v.s + v.d;
  return { day: today, streamMb: Math.round(t.s / MB), dlMb: Math.round(t.d / MB), totalMb: Math.round((t.s + t.d) / MB), monthMb: Math.round(m / MB) };
}
