import crypto from 'node:crypto';
export function makeResponseCache(ttlMs = 4_000, max = 256) {
  const entries = new Map<string, {value: any; expiry: number}>();
  return {
    get(key: string, build: () => any, at = Date.now()) {
      const item = entries.get(key);
      if (item && item.expiry > at) return item.value;
      if (entries.size >= max && !entries.has(key)) entries.delete(entries.keys().next().value!);
      const value = build(); entries.set(key, {value, expiry: at + ttlMs}); return value;
    }, get size() { return entries.size; }, clear() { entries.clear(); },
  };
}
export function sendCatalogJson(req: any, res: any, body: any) {
  const data = JSON.stringify(body);
  const etag = 'W/"' + crypto.createHash('sha256').update(data).digest('base64url').slice(0, 27) + '"';
  res.set('ETag', etag);
  // Revalidate every time: an auto-unlive must not keep a stale catalog at the edge/browser.
  // The small internal memo still avoids repeated DB work and ETag yields a zero-body 304.
  res.set('Cache-Control', 'private, no-cache, must-revalidate');
  const tag = String(req.headers['if-none-match'] || '');
  if (tag.split(',').some((candidate: string) => candidate.trim() === '*' || candidate.trim().replace(/^W\//, '') === etag.replace(/^W\//, ''))) return res.status(304).end();
  return res.type('application/json').send(data);
}
