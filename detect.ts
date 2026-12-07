/**
 * Video checks that need only what Telegram already tells us (no download, no ffprobe).
 * Pure functions: easy to test, safe to call on every video.
 */
export type MediaFacts = {
  duration: number; size: number; width: number; height: number; mime: string;
  document: boolean; transportStream: boolean; forwarded: boolean;
};
export type VideoCheck = { flags: string[]; review: boolean };

const GB2 = 2 * 1024 * 1024 * 1024;
// Flags that mean "a human should look at this one". The others are information only.
const REVIEW = new Set(['no_duration', 'too_short', 'tiny_file', 'low_bitrate', 'oversized']);

export function checkVideo(m: MediaFacts): VideoCheck {
  const flags: string[] = [];
  const dur = Number(m.duration) || 0, size = Number(m.size) || 0;
  if (!dur) flags.push('no_duration');
  else if (dur < 3) flags.push('too_short');
  if (size && size < 100 * 1024 && dur > 5) flags.push('tiny_file');
  // under ~40 kbit/s for a lecture of 30 s or more is almost always a cut or broken upload
  if (dur >= 30 && size && (size * 8) / dur < 40_000) flags.push('low_bitrate');
  if (size > GB2) flags.push('oversized');
  if (!m.document && (!m.width || !m.height)) flags.push('no_resolution');
  if (m.transportStream) flags.push('needs_remux');
  if (m.document) flags.push('sent_as_file');
  if (m.forwarded) flags.push('forwarded');
  return { flags, review: flags.some(f => REVIEW.has(f)) };
}

export type GapReport = { first: number; last: number; count: number; missing: number[]; duplicates: number[] };

/**
 * Numbers come from captions like "#122/963". Only the first number is used; the total is never needed,
 * so it can change (945 to 950) without any effect here.
 * Returns null when there are fewer than two numbered videos.
 */
export function findGaps(seqs: Array<number | null | undefined>, maxList = 200): GapReport | null {
  const nums = seqs.filter((x): x is number => typeof x === 'number' && Number.isInteger(x) && x > 0);
  if (nums.length < 2) return null;
  const seen = new Set<number>(), dup = new Set<number>();
  for (const n of nums) (seen.has(n) ? dup : seen).add(n);
  const sorted = [...seen].sort((a, b) => a - b);
  const first = sorted[0], last = sorted[sorted.length - 1];
  const missing: number[] = [];
  for (let n = first; n <= last && missing.length < maxList; n++) if (!seen.has(n)) missing.push(n);
  return { first, last, count: sorted.length, missing, duplicates: [...dup].sort((a, b) => a - b).slice(0, maxList) };
}
