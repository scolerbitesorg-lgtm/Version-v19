import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
// Postgres requires the param array length to equal the highest $n (SQLite tolerates a mismatch).
function topCount(s) { let d = 0, n = 0, any = false, q = null;
  for (const ch of s) { if (q) { if (ch === q) q = null; continue; }
    if (ch === "'" || ch === '"' || ch === '`') { q = ch; any = true; continue; }
    if ('([{'.includes(ch)) d++; else if (')]}'.includes(ch)) d--; else if (ch === ',' && d === 0) { n++; continue; }
    if (!/\s/.test(ch)) any = true; }
  return any ? n + 1 : 0; }
test('pg query param counts match placeholders', () => {
  const bad = [];
  for (const f of ['ppdl.ts', 'cluster.ts', 'ppegress.ts', 'server.ts']) {
    const s = fs.readFileSync(new URL('../' + f, import.meta.url), 'utf8');
    const re = /\.query\(\s*(['`])((?:(?!\1)[\s\S])*?)\1\s*,\s*\[/g; let m;
    while ((m = re.exec(s))) {
      let i = re.lastIndex, d = 1, q = null;
      for (; i < s.length && d; i++) { const ch = s[i]; if (q) { if (ch === q) q = null; continue; }
        if (ch === "'" || ch === '"' || ch === '`') q = ch; else if ('([{'.includes(ch)) d++; else if (')]}'.includes(ch)) d--; }
      const arr = s.slice(re.lastIndex, i - 1);
      const ph = [...m[2].matchAll(/\$(\d+)/g)].map((x) => +x[1]);
      const mx = ph.length ? Math.max(...ph) : 0;
      if (mx !== topCount(arr)) bad.push(f + ':' + s.slice(0, m.index).split('\n').length);
    }
  }
  assert.deepEqual(bad, []);
});
