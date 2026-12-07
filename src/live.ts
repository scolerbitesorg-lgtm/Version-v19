// Live updates: one shared SSE stream per tab (GET /api/live), with a quiet polling fallback
// (GET /api/live/state every ~10s) when the stream cannot connect or the node is full.
// Components subscribe with onLive('cat' | 'me', fn): 'cat' = the catalog changed (refetch the
// current view), 'me' = the signed-in user's points view (payload matches /api/dl/me).
import { getApiBase } from './config';
import { ppUid } from './pptrack';

type Handler = (data: any) => void;
const catHandlers = new Set<Handler>();
const meHandlers = new Set<Handler>();
let started = false;

export function onLive(kind: 'cat' | 'me', f: Handler): () => void {
  const set = kind === 'cat' ? catHandlers : meHandlers;
  set.add(f);
  start();
  return () => set.delete(f);
}
const fire = (set: Set<Handler>, d: any) => { for (const f of [...set]) { try { f(d); } catch {} } };

function start() {
  if (started || typeof window === 'undefined' || typeof document === 'undefined') return;
  started = true;
  const url = () => getApiBase() + '/api/live' + (ppUid() ? '?u=' + encodeURIComponent(ppUid()) : '');
  let es: EventSource | null = null, errs = 0, helloT: any = null, pollT: any = null, lastV = 0, lastMe = '';

  const poll = async () => {
    try {
      const r = await fetch(getApiBase() + '/api/live/state' + (ppUid() ? '?u=' + encodeURIComponent(ppUid()) : ''), { cache: 'no-store' });
      const d = await r.json();
      if (d?.ok) {
        if (lastV && d.v > lastV) fire(catHandlers, { v: d.v });
        lastV = d.v || lastV;
        if (d.me) { const s = JSON.stringify(d.me); if (s !== lastMe) { lastMe = s; fire(meHandlers, d.me); } }
      }
    } catch {}
  };
  const startPolling = () => {
    if (pollT) return;
    void poll();
    pollT = setInterval(() => { if (!document.hidden) void poll(); }, 10_000);
  };
  const connect = () => {
    if (pollT) return; // already on the fallback
    try { es = new EventSource(url()); } catch { startPolling(); return; }
    errs = 0;
    helloT = setTimeout(() => { errs = 2; es?.close(); startPolling(); }, 6000); // no hello in 6s: something eats SSE
    es.addEventListener('hello', (e) => {
      if (helloT) { clearTimeout(helloT); helloT = null; }
      try { const d = JSON.parse((e as MessageEvent).data); if (lastV && d.v > lastV) fire(catHandlers, d); lastV = d.v || lastV; } catch {}
    });
    es.addEventListener('cat', (e) => { try { const d = JSON.parse((e as MessageEvent).data); lastV = d.v || lastV; fire(catHandlers, d); } catch { fire(catHandlers, {}); } });
    es.addEventListener('me', (e) => { try { const d = JSON.parse((e as MessageEvent).data); lastMe = JSON.stringify(d); fire(meHandlers, d); } catch {} });
    es.onopen = () => { errs = 0; };
    es.onerror = () => {
      if (++errs >= 2) { es?.close(); es = null; startPolling(); } // proxies that kill SSE: poll instead
    };
  };
  // Reconnect when the tab wakes up (lid closed, phone slept): the stream is likely dead.
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) return;
    if (es && es.readyState === EventSource.CLOSED) { es = null; errs = 0; connect(); }
    else if (pollT) void poll();
  });
  connect();
}
