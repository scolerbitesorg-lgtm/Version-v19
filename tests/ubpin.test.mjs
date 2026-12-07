import test from 'node:test';
import assert from 'node:assert/strict';
import { filterSessionsForNode, createUserbotPool } from '../userbot.ts';

test('filterSessionsForNode: pinned sessions connect only on their node, unpinned only on the leader', () => {
  const ss = [{ id: 'a', value: 'sa' }, { id: 'b', value: 'sb' }, { id: 'c', value: 'sc' }];
  const pins = { a: 'node1', b: 'node2' }; // c unpinned
  const pinOf = (id) => pins[id] || '';
  assert.deepEqual(filterSessionsForNode(ss, pinOf, 'node1', true).map((s) => s.id), ['a', 'c'], 'leader uses its pin + unpinned');
  assert.deepEqual(filterSessionsForNode(ss, pinOf, 'node1', false).map((s) => s.id), ['a'], 'replica uses only its own pin');
  assert.deepEqual(filterSessionsForNode(ss, pinOf, 'node2', false).map((s) => s.id), ['b']);
  assert.deepEqual(filterSessionsForNode(ss, pinOf, 'node3', false).map((s) => s.id), [], 'a node with no pin connects nothing');
  assert.deepEqual(filterSessionsForNode(ss, pinOf, 'node3', true).map((s) => s.id), ['c'], 'new leader adopts unpinned');
});

test('two nodes never connect the same session: each pool only sees its own filtered view', async () => {
  const stored = [
    { id: 's1', label: 'one', hint: '', value: 'sess-one' },
    { id: 's2', label: 'two', hint: '', value: 'sess-two' },
  ];
  const pins = { s1: 'node1', s2: 'node2' };
  const mk = (nodeId) => createUserbotPool({ env: {}, max: 4,
    sessions: () => filterSessionsForNode(stored, (id) => pins[id] || '', nodeId, false),
    makeClient: async (v) => ({ session: v, disconnect: async () => {} }) });
  const p1 = mk('node1'), p2 = mk('node2'), p3 = mk('node3');
  const c1 = await p1.acquire(), c2 = await p2.acquire();
  assert.equal(c1.client.session, 'sess-one');
  assert.equal(c2.client.session, 'sess-two');
  c1.release(true); c2.release(true);
  assert.equal(await p3.acquire(), null, 'node with no pinned session connects nothing');
  // leadership change: node3 becomes leader and adopts any unpinned session
  const p4 = createUserbotPool({ env: {}, max: 4,
    sessions: () => filterSessionsForNode([...stored, { id: 's3', label: 'three', hint: '', value: 'sess-three' }], (id) => pins[id] || '', 'node3', true),
    makeClient: async (v) => ({ session: v, disconnect: async () => {} }) });
  const c4 = await p4.acquire();
  assert.equal(c4.client.session, 'sess-three', 'leader adopts the unpinned session');
  c4.release(true);
});

import { dedupeSessionRows, envSessionBlocked } from '../userbot.ts';

test('dedupeSessionRows: one keeper per string, deterministic across nodes, conflict logged', () => {
  const logs = [];
  const rows = [
    { id: 'b2', value: 'same' }, { id: 'a1', value: 'same' }, { id: 'c3', value: 'other' },
  ];
  const pins = { a1: 'node-b', b2: 'node-a' }; // c3 unpinned
  const pinOf = (id) => pins[id] || '';
  const keep = dedupeSessionRows(rows, pinOf, (...a) => logs.push(a.join(' ')));
  assert.deepEqual(keep.map((r) => r.id).sort(), ['b2', 'c3'], 'lowest pin (node-a) wins for the duplicated string');
  assert.equal(logs.length, 1);
  assert.match(logs[0], /duplicate session string/);
  assert.match(logs[0], /using b2|uses b2/);
  // same winner computed on any node (same inputs, same order)
  const keep2 = dedupeSessionRows([...rows].reverse(), pinOf);
  assert.deepEqual(keep2.map((r) => r.id).sort(), ['b2', 'c3']);
  // no duplicates -> no log
  const quiet = [];
  dedupeSessionRows([{ id: 'x', value: '1' }, { id: 'y', value: '2' }], () => '', (...a) => quiet.push(a));
  assert.equal(quiet.length, 0);
});

test('envSessionBlocked: env string conflicting with a store row is refused on the wrong node', () => {
  const rows = [{ id: 's1', value: 'env-str' }, { id: 's2', value: 'other' }];
  const pins = { s1: 'node-a' };
  const pinOf = (id) => pins[id] || '';
  assert.equal(envSessionBlocked('env-str', rows, pinOf, 'node-a', false), null, 'pin owner may connect');
  assert.deepEqual(envSessionBlocked('env-str', rows, pinOf, 'node-b', false), { id: 's1', pin: 'node-a' }, 'other node blocked');
  assert.equal(envSessionBlocked('different', rows, pinOf, 'node-b', false), null, 'no match, no block');
  // unpinned store row: leader may connect, replica blocked
  const rows2 = [{ id: 's3', value: 'env-str' }];
  const noPin = () => '';
  assert.equal(envSessionBlocked('env-str', rows2, noPin, 'node-b', true), null, 'leader may use unpinned');
  assert.deepEqual(envSessionBlocked('env-str', rows2, noPin, 'node-b', false), { id: 's3', pin: '' }, 'replica blocked from leader-only string');
  assert.equal(envSessionBlocked('', rows2, noPin, 'node-b', false), null, 'empty env never blocked');
});
