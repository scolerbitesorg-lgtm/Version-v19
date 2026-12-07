import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { newDb } from 'pg-mem';
import { createCluster, dumpDb, applyDb, listSnapshotTables, probeNode } from '../cluster.ts';

function mkSqlite() {
  const d = new DatabaseSync(':memory:');
  d.exec(`CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT);
  CREATE TABLE items(id TEXT PRIMARY KEY, title TEXT NOT NULL, blobcol BLOB);
  CREATE VIRTUAL TABLE items_fts USING fts5(title, content='items', content_rowid='rowid');
  CREATE TRIGGER items_ai AFTER INSERT ON items BEGIN INSERT INTO items_fts(rowid,title) VALUES (new.rowid,new.title); END;
  CREATE TRIGGER items_ad AFTER DELETE ON items BEGIN INSERT INTO items_fts(items_fts,rowid,title) VALUES('delete',old.rowid,old.title); END;
  CREATE TABLE audit(id INTEGER PRIMARY KEY AUTOINCREMENT, what TEXT);`);
  return d;
}

test('snapshot dump/apply copies data, keeps fts consistent, skips audit', () => {
  const a = mkSqlite(), b = mkSqlite();
  a.prepare('INSERT INTO items(id,title,blobcol) VALUES(?,?,?)').run('1', 'Algebra lecture', new Uint8Array([1, 2, 3]));
  a.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('2', 'Geometry');
  a.prepare("INSERT INTO kv VALUES('site','x')").run();
  a.prepare("INSERT INTO audit(what) VALUES('private')").run();
  b.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('old', 'Stale row');
  assert.ok(!listSnapshotTables(a).includes('audit'));
  const r = applyDb(b, dumpDb(a));
  assert.equal(r.rows, 3);
  assert.deepEqual(b.prepare('SELECT id FROM items ORDER BY id').all().map((x) => x.id), ['1', '2']);
  assert.equal(b.prepare("SELECT count(*) c FROM items_fts WHERE items_fts MATCH 'algebra'").get().c, 1);
  assert.equal(b.prepare("SELECT count(*) c FROM items_fts WHERE items_fts MATCH 'stale'").get().c, 0);
  assert.deepEqual([...b.prepare("SELECT blobcol FROM items WHERE id='1'").get().blobcol], [1, 2, 3]);
  assert.equal(b.prepare('SELECT count(*) c FROM audit').get().c, 0);
});

function node(pg, id, role, clock, sqlite, ver, guard = false) {
  const { Client } = pg.adapters.createPg();
  const ev = [];
  const c = createCluster({
    connect: async () => { const cl = new Client(); await cl.connect(); return cl; },
    nodeId: id, publicUrl: `https://${id}.example`, role, syncMs: 60_000, now: () => clock.t, log: () => {},
    snapshot: { version: () => ver.n, dump: () => dumpDb(sqlite), apply: (b) => { applyDb(sqlite, b); ver.n++; } },
    health: () => (guard ? { ok: 1, leaseGuard: 1 } : { ok: 1 }), onLeader: (v) => ev.push(v),
  });
  return { c, ev, sqlite, ver };
}

test('one leader, replica pulls, failover, health list', async () => {
  const pg = newDb(); const clock = { t: 1_000_000 };
  const A = node(pg, 'A', 'auto', clock, mkSqlite(), { n: 1 });
  const B = node(pg, 'B', 'auto', clock, mkSqlite(), { n: 1 });
  const R = node(pg, 'R', 'replica', clock, mkSqlite(), { n: 1 });
  A.sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('v1', 'Lecture 1');
  await A.c.tick(); await B.c.tick(); await R.c.tick();
  assert.equal(A.c.isLeader(), true);
  assert.equal(B.c.isLeader(), false);
  assert.equal(R.c.isLeader(), false);
  assert.equal(R.sqlite.prepare('SELECT count(*) c FROM items').get().c, 1, 'replica got seed snapshot');
  assert.equal(B.sqlite.prepare('SELECT count(*) c FROM items').get().c, 1);
  // change on leader reaches replicas in the next slot
  clock.t += 60_000;
  A.sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('v2', 'Lecture 2'); A.ver.n++;
  await A.c.tick(); await B.c.tick(); await R.c.tick();
  assert.equal(R.sqlite.prepare('SELECT count(*) c FROM items').get().c, 2);
  assert.equal(A.c.isLeader(), true);
  // replica never takes the lease; unchanged leader pushes nothing
  const pushes = A.c.status().pushes;
  clock.t += 60_000; await A.c.tick();
  assert.equal(A.c.status().pushes, pushes);
  assert.equal(R.c.nodes().length, 3);
  assert.ok(R.c.nodes().every((n) => n.healthy));
  assert.equal(R.c.leaderUrl(), 'https://A.example');
  // leader dies: lease (2.5 slots) expires, B takes over with the newest data, R stays replica
  clock.t += 60_000 * 3;
  await B.c.tick(); await R.c.tick();
  assert.equal(B.c.isLeader(), true);
  assert.equal(R.c.isLeader(), false);
  assert.equal(B.sqlite.prepare('SELECT count(*) c FROM items').get().c, 2);
  assert.equal(R.c.leaderUrl(), 'https://B.example');
  assert.equal(R.c.nodes().find((n) => n.id === 'A').healthy, false);
  // old leader comes back: it must not steal the lease and must step down
  await A.c.tick();
  assert.equal(A.c.isLeader(), false);
  assert.deepEqual(A.ev, [true, false]);
});

test('freshness port: leader pushes on real change, never re-pushes an unchanged catalog', async () => {
  const pg = newDb(); const clock = { t: 1_000_000 };
  const sqlite = mkSqlite();
  sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('v1', 'Lecture 1');
  const fresh = { n: 0 }; // pp2FreshMs equivalent: bookkeeping bumps the version counter, NOT this
  const ver = { n: 1 };
  const { Client } = pg.adapters.createPg();
  const c = createCluster({
    connect: async () => { const cl = new Client(); await cl.connect(); return cl; },
    nodeId: 'L', publicUrl: 'https://L.example', role: 'auto', syncMs: 60_000, now: () => clock.t, log: () => {},
    snapshot: {
      version: () => ver.n, dump: () => dumpDb(sqlite),
      apply: (b) => { applyDb(sqlite, b); ver.n++; },
      freshMs: () => fresh.n, hasData: () => true,
    },
    health: () => ({ ok: 1 }), onLeader: () => {},
  });
  await c.tick();
  assert.equal(c.isLeader(), true);
  assert.equal(c.status().pushes, 1, 'no snapshot yet: leader publishes its local state');
  // bookkeeping ticks with no real change: version moves, freshness does not -> no re-push
  for (let i = 0; i < 3; i++) { clock.t += 60_000; ver.n++; await c.tick(); }
  assert.equal(c.status().pushes, 1, 'unchanged catalog is not re-serialized to PG');
  // a real mutation advances freshness past the last push -> exactly one more push
  sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('v2', 'Lecture 2');
  fresh.n = clock.t + 1; ver.n++;
  await c.tick();
  assert.equal(c.status().pushes, 2, 'real change pushes once');
  clock.t += 60_000; await c.tick();
  assert.equal(c.status().pushes, 2, 'and then it is quiet again');
  c.stop();
});

test('only one of many simultaneous contenders wins the lease', async () => {
  const pg = newDb(); const clock = { t: 5_000_000 };
  const ns = ['a', 'b', 'c', 'd'].map((i) => node(pg, i, 'auto', clock, mkSqlite(), { n: 1 }));
  await Promise.all(ns.map((n) => n.c.tick()));
  assert.equal(ns.filter((n) => n.c.isLeader()).length, 1);
});

test('clean stop hands the lease over at once', async () => {
  const pg = newDb(); const clock = { t: 9_000_000 };
  const A = node(pg, 'A', 'auto', clock, mkSqlite(), { n: 1 });
  const B = node(pg, 'B', 'auto', clock, mkSqlite(), { n: 1 });
  await A.c.tick(); await B.c.tick(); await A.c.stop();
  await B.c.tick();
  assert.equal(B.c.isLeader(), true);
});

test('DB outage: leader keeps leading inside its lease, steps down after it', async () => {
  const pg = newDb(); const clock = { t: 7_000_000 }; let down = false;
  const { Client } = pg.adapters.createPg();
  const sq = mkSqlite(); const ev = [];
  const c = createCluster({ connect: async () => { if (down) throw new Error('db down'); const x = new Client(); await x.connect(); return x; },
    nodeId: 'A', publicUrl: 'u', role: 'auto', syncMs: 60_000, now: () => clock.t, log: () => {},
    snapshot: { version: () => 1, dump: () => dumpDb(sq), apply: () => {} }, health: () => ({}), onLeader: (v) => ev.push(v) });
  await c.tick(); assert.equal(c.isLeader(), true);
  down = true; clock.t += 60_000; await c.tick(); assert.equal(c.isLeader(), true);
  clock.t += 200_000; await c.tick(); assert.equal(c.isLeader(), false);
  assert.match(c.status().lastErr, /db down/);
});

import { pickNode } from '../src/cluster-client.ts';
test('client picker: skips dead and overloaded nodes, takes the fastest healthy one', async () => {
  const delays = { 'https://a': 80, 'https://b': 10, 'https://c': 5, 'https://d': 1 };
  const f = async (u) => {
    const base = u.replace(/\/api\/.*/, '');
    if (u.endsWith('/api/cluster/nodes')) { if (base !== 'https://a') throw new Error('x'); return { json: async () => ({ nodes: [{ url: 'https://b' }, { url: 'https://c' }, { url: 'https://d/' }] }) }; }
    await new Promise((r) => setTimeout(r, delays[base]));
    if (base === 'https://d') throw new Error('down');
    return { json: async () => ({ ok: true, streamsActive: base === 'https://c' ? 95 : 3, maxStreams: 100 }) };
  };
  assert.equal(await pickNode(['https://a'], 500, f), 'https://b');
  assert.equal(await pickNode(['https://zzz'], 50, async () => { throw new Error('no'); }), null);
});

import { cgroupMemLimit, cgroupMemUsed, shedLimitMb, boxFacts } from '../ppspeed.ts';
test('memory limit comes from the cgroup, not host RAM', () => {
  const host = 64 * 1024 ** 3;
  const files = (m) => (f) => { if (f in m) return m[f]; throw new Error('ENOENT'); };
  assert.equal(cgroupMemLimit(files({ '/sys/fs/cgroup/memory.max': '536870912\n' }), host), 536870912);
  assert.equal(cgroupMemLimit(files({ '/sys/fs/cgroup/memory.max': 'max\n' }), host), 0);
  assert.equal(cgroupMemLimit(files({ '/sys/fs/cgroup/memory/memory.limit_in_bytes': '268435456' }), host), 268435456);
  assert.equal(cgroupMemLimit(files({ '/sys/fs/cgroup/memory/memory.limit_in_bytes': '9223372036854771712' }), host), 0, 'v1 "unlimited"');
  assert.equal(cgroupMemLimit(files({}), host), 0);
  assert.equal(cgroupMemUsed(files({ '/sys/fs/cgroup/memory.current': '1048576' })), 1048576);
  // shed threshold follows the container: 512 MB box sheds at ~358 MB RSS, a 64 GB host is capped at 6 GB
  assert.equal(shedLimitMb(512 * 1024 ** 2), 358);
  assert.equal(shedLimitMb(host), 6144);
  const b = boxFacts('/tmp');
  assert.ok(b.rssMb > 0 && 'memLimitMb' in b && b.rssShedMb > 0);
});

test('sync-guard: a stale snapshot never wipes fresher local data across failovers', async () => {
  const pg = newDb(); const clock = { t: 2_000_000 };
  const mkNode = (id) => {
    const { Client } = pg.adapters.createPg();
    const sqlite = mkSqlite(); const ver = { n: 0 }; const fresh = { ms: 0 };
    const logs = [];
    const c = createCluster({
      connect: async () => { const cl = new Client(); await cl.connect(); return cl; },
      nodeId: id, publicUrl: `https://${id}.example`, role: 'auto', syncMs: 60_000, now: () => clock.t,
      log: (...a) => logs.push(a.map(String).join(' ')),
      snapshot: { version: () => ver.n, dump: () => dumpDb(sqlite), apply: (b) => { applyDb(sqlite, b); ver.n++; }, freshMs: () => fresh.ms },
      health: () => ({}), onLeader: () => {},
    });
    return { c, sqlite, ver, fresh, logs };
  };
  const A = mkNode('A'), B = mkNode('B');
  // A leads and publishes its seed data
  A.sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('seed', 'Seed'); A.ver.n++; A.fresh.ms = clock.t;
  await A.c.tick(); await B.c.tick();
  assert.equal(A.c.isLeader(), true);
  assert.equal(B.sqlite.prepare('SELECT count(*) c FROM items').get().c, 1, 'replica got the seed snapshot');
  // A stages a batch and crashes BEFORE its next push: the batch exists only in A's local sqlite
  clock.t += 1000;
  A.sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('batch', 'Staged batch'); A.ver.n++; A.fresh.ms = clock.t;
  // lease expires, B takes over: B pulls the (stale) snapshot it already has, loses nothing, and must NOT push
  clock.t += 60_000 * 3; const pushesB = B.c.status().pushes;
  await B.c.tick();
  assert.equal(B.c.isLeader(), true);
  assert.equal(B.sqlite.prepare('SELECT count(*) c FROM items').get().c, 1);
  assert.equal(B.c.status().pushes, pushesB, 'B had no local mutations, so the snapshot stays stale');
  // A restarts (fresh.ms persisted) as a replica: the stale snapshot must NOT wipe its newer local data
  await A.c.tick();
  assert.equal(A.c.isLeader(), false);
  assert.equal(A.sqlite.prepare('SELECT count(*) c FROM items').get().c, 2, 'no wipe: A kept its unpushed batch');
  // A leads again: it pushes its fresher local state instead of pulling, and B converges
  clock.t += 60_000 * 3;
  await A.c.tick();
  assert.equal(A.c.isLeader(), true);
  await B.c.tick();
  assert.equal(B.sqlite.prepare('SELECT count(*) c FROM items').get().c, 2, 'B received the batch via A push');
  assert.equal(A.sqlite.prepare('SELECT count(*) c FROM items').get().c, 2, 'A never lost data');
});

test('sync-guard: leader with unpushed changes pushes on the dirty timer path (freshMs > lastPushMs)', async () => {
  const pg = newDb(); const clock = { t: 4_000_000 };
  const { Client } = pg.adapters.createPg();
  const sqlite = mkSqlite(); const ver = { n: 0 }; const fresh = { ms: 0 };
  const c = createCluster({
    connect: async () => { const cl = new Client(); await cl.connect(); return cl; },
    nodeId: 'A', publicUrl: 'u', role: 'auto', syncMs: 60_000, now: () => clock.t, log: () => {},
    snapshot: { version: () => ver.n, dump: () => dumpDb(sqlite), apply: (b) => { applyDb(sqlite, b); ver.n++; }, freshMs: () => fresh.ms },
    health: () => ({}), onLeader: () => {},
  });
  sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('x', 'X'); ver.n++; fresh.ms = clock.t;
  await c.tick();
  assert.equal(c.isLeader(), true);
  assert.equal(c.status().pushes, 1, 'first tick published local state');
  assert.ok(c.status().lastPushMs > 0, 'lastPushMs tracked');
  // mutate again: the next tick (dirty timer calls the same tick) pushes because freshMs > lastPushMs
  clock.t += 1000;
  sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('y', 'Y'); ver.n++; fresh.ms = clock.t;
  await c.tick();
  assert.equal(c.status().pushes, 2, 'unpushed local change pushed within the tick');
});

test('snapshot dump/apply is faithful for every table and value type', () => {
  const a = new DatabaseSync(':memory:');
  a.exec(`CREATE TABLE t1(id TEXT PRIMARY KEY, n INTEGER, r REAL, b BLOB, s TEXT, nu TEXT);
          CREATE TABLE t2(x INTEGER PRIMARY KEY, flag INTEGER NOT NULL DEFAULT 0);`);
  a.prepare('INSERT INTO t1 VALUES(?,?,?,?,?,?)').run('k1', 0, 0.3333333333333333, new Uint8Array([0, 255, 1, 127]), 'हिंदी टाइटल #001/509', null);
  a.prepare('INSERT INTO t1 VALUES(?,?,?,?,?,?)').run('k2', -5, 1e-10, null, '', null);
  a.prepare('INSERT INTO t2 VALUES(?,?)').run(1, 0);
  const b = new DatabaseSync(':memory:');
  b.exec(`CREATE TABLE t1(id TEXT PRIMARY KEY, n INTEGER, r REAL, b BLOB, s TEXT, nu TEXT);
          CREATE TABLE t2(x INTEGER PRIMARY KEY, flag INTEGER NOT NULL DEFAULT 0);`);
  b.prepare("INSERT INTO t1(id) VALUES('stale-row-must-die')").run();
  applyDb(b, dumpDb(a));
  const norm = (rows) => rows.map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, v instanceof Uint8Array ? 'b64:' + Buffer.from(v).toString('base64') : v])));
  assert.deepEqual(norm(b.prepare('SELECT * FROM t1 ORDER BY id').all()), norm(a.prepare('SELECT * FROM t1 ORDER BY id').all()));
  assert.deepEqual(norm(b.prepare('SELECT * FROM t2 ORDER BY x').all()), norm(a.prepare('SELECT * FROM t2 ORDER BY x').all()));
});

test('sync-guard: a leader with content but no recorded lineage publishes its local state (wiped follower recovers)', async () => {
  const pg = newDb(); const clock = { t: 6_000_000 };
  const mkNode = (id) => {
    const { Client } = pg.adapters.createPg();
    const sqlite = mkSqlite(); const ver = { n: 0 }; const fresh = { ms: 0 };
    const logs = [];
    const c = createCluster({
      connect: async () => { const cl = new Client(); await cl.connect(); return cl; },
      nodeId: id, publicUrl: `https://${id}.example`, role: 'auto', syncMs: 60_000, now: () => clock.t,
      log: (...a) => logs.push(a.map(String).join(' ')),
      snapshot: {
        version: () => ver.n, dump: () => dumpDb(sqlite),
        apply: (b, meta) => { applyDb(sqlite, b); ver.n++; if (meta) fresh.ms = Math.max(fresh.ms, meta.atMs); },
        freshMs: () => fresh.ms,
        hasData: () => sqlite.prepare('SELECT count(*) c FROM items').get().c > 0,
      },
      health: () => ({}), onLeader: () => {},
    });
    return { c, sqlite, ver, fresh, logs };
  };
  // X leads and pushes an OLD catalog
  const X = mkNode('X');
  X.sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('old', 'Old lecture'); X.ver.n++; X.fresh.ms = clock.t;
  await X.c.tick();
  assert.equal(X.c.isLeader(), true);
  // A has the REAL catalog locally but no lineage (first boot after upgrade: fresh.ms = 0, appliedKey unknown)
  const A = mkNode('A');
  A.sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('real', 'Real lecture'); A.ver.n++;
  await X.c.stop(); // hand the lease over
  await A.c.tick();
  assert.equal(A.c.isLeader(), true);
  assert.equal(A.c.status().pushes, 1, 'no-lineage leader published its local state');
  assert.ok(A.logs.some((l) => l.includes('no recorded lineage')), 'the publish is greppable');
  assert.equal(A.sqlite.prepare('SELECT count(*) c FROM items').get().c, 1, 'A kept its own catalog (never pulled over it)');
  assert.equal(A.sqlite.prepare('SELECT id FROM items').get().id, 'real');
  // a wiped follower recovers A's catalog from the snapshot A just pushed
  const W = mkNode('W');
  await W.c.tick();
  assert.equal(W.sqlite.prepare('SELECT id FROM items').get().id, 'real', 'wiped follower recovered the leader catalog');
});

test('snapshot history: every push is kept, pruned to the newest 10', async () => {
  const pg = newDb(); const clock = { t: 9_000_000 };
  const { Client } = pg.adapters.createPg();
  const sqlite = mkSqlite(); const ver = { n: 0 }; const fresh = { ms: 0 };
  const c = createCluster({
    connect: async () => { const cl = new Client(); await cl.connect(); return cl; },
    nodeId: 'H', publicUrl: 'https://h.example', role: 'auto', syncMs: 60_000, now: () => clock.t, log: () => {},
    snapshot: {
      version: () => ver.n, dump: () => dumpDb(sqlite),
      apply: (b, meta) => { applyDb(sqlite, b); ver.n++; if (meta) fresh.ms = Math.max(fresh.ms, meta.atMs); },
      freshMs: () => fresh.ms, hasData: () => sqlite.prepare('SELECT count(*) c FROM items').get().c > 0,
    },
    health: () => ({}), onLeader: () => {},
  });
  sqlite.prepare('INSERT INTO items(id,title) VALUES(?,?)').run('v0', 'Lecture 0'); ver.n++; fresh.ms = clock.t;
  await c.tick(); // becomes leader, pushes v0
  assert.equal(c.status().pushes, 1);
  for (let i = 1; i <= 11; i++) {
    clock.t += 1000; fresh.ms = clock.t; ver.n++;
    await c.tick();
  }
  assert.equal(c.status().pushes, 12);
  const q = new Client(); await q.connect();
  const cnt = await q.query('SELECT count(*) c FROM cl_snapshots');
  assert.equal(Number(cnt.rows[0].c), 10, 'history pruned to the newest 10 snapshots');
  const top = await q.query('SELECT ver FROM cl_snapshots ORDER BY ver DESC LIMIT 1');
  const cur = await q.query('SELECT ver FROM cl_snapshot WHERE id=1');
  assert.equal(String(top.rows[0].ver), String(cur.rows[0].ver), 'newest history row matches the live snapshot');
  await q.end();
});

test('probeNode: carries the gate header, reports HTTP errors and timeouts', async () => {
  const http = await import('node:http');
  const srv = http.createServer((req, res) => {
    if (req.headers['x-rb-gate'] !== 's3cret') { res.writeHead(404); res.end('not found'); return; }
    if (req.url === '/api/cluster/self') { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ ok: true, node: 'N' })); return; }
    res.writeHead(500); res.end();
  });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const port = srv.address().port;
  const base = `http://127.0.0.1:${port}`;
  const noGate = await probeNode(base, 1000);
  assert.equal(noGate.ok, false, 'header-less probe is rejected at the gate (this was the Servers-tab bug)');
  assert.equal(noGate.err, 'HTTP 404');
  const withGate = await probeNode(base, 1000, 's3cret');
  assert.equal(withGate.ok, true, 'gated probe gets the live self-info');
  assert.equal(withGate.info.node, 'N');
  const down = await probeNode('http://127.0.0.1:1', 300, 's3cret');
  assert.equal(down.ok, false);
  srv.close();
});

test('lease guard: a hub-v5 node takes the lease from an old-build holder, guard holders are never displaced, old builds cannot win it back', async () => {
  const pg = newDb(); const clock = { t: 5_000_000 };
  const OLD = node(pg, 'OLD', 'auto', clock, mkSqlite(), { n: 1 });
  const G1 = node(pg, 'G1', 'auto', clock, mkSqlite(), { n: 1 }, true);
  const G2 = node(pg, 'G2', 'auto', clock, mkSqlite(), { n: 1 }, true);
  await OLD.c.tick();
  assert.equal(OLD.c.isLeader(), true);
  await G1.c.tick();                       // takes the lease from the old build at once (no expiry wait)
  assert.equal(G1.c.isLeader(), true);
  await OLD.c.tick();                      // old build cannot win it back while G1 renews
  assert.equal(OLD.c.isLeader(), false);
  await G2.c.tick();                       // a second guard node does not steal from a guard holder
  assert.equal(G2.c.isLeader(), false); assert.equal(G1.c.isLeader(), true);
  await G1.c.tick(); await OLD.c.tick();
  assert.equal(G1.c.isLeader(), true); assert.equal(OLD.c.isLeader(), false);
  // availability: if the guard holder dies, the lease expires and anyone can take it
  clock.t += 10 * 60_000;
  await OLD.c.tick();
  assert.equal(OLD.c.isLeader(), true);
});
