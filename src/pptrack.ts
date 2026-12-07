// Invisible analytics (Nov 1 2026): an anonymous device id + watch-time heartbeats.
// Nothing here renders anything for normal users, never touches the player, never blocks playback.
import { getApiBase } from './config';
const K = 'pp_uid';
let uid = '';
let helloP: Promise<void> | null = null;

function readUid(): string {
  try {
    const v = localStorage.getItem(K);
    if (v) return v;
  } catch {}
  try {
    const m = document.cookie.match(/(?:^|;\s*)pp_uid=([A-Za-z0-9_-]{20,40})/);
    if (m) return m[1];
  } catch {}
  return '';
}
function saveUid(v: string) {
  try { localStorage.setItem(K, v); } catch {}
  try {
    document.cookie = `pp_uid=${v}; max-age=63072000; path=/; SameSite=Lax${location.protocol === 'https:' ? '; Secure' : ''}`;
  } catch {}
}
function send(path: string, obj: any, beacon = false): Promise<any> {
  const body = JSON.stringify(obj);
  try {
    if (beacon && navigator.sendBeacon && navigator.sendBeacon(getApiBase() + path, new Blob([body], { type: 'text/plain' }))) return Promise.resolve(null);
  } catch {}
  return fetch(getApiBase() + path, { method: 'POST', body, headers: { 'Content-Type': 'text/plain' }, keepalive: true, credentials: 'omit' })
    .then((r) => r.json())
    .catch(() => null);
}
function showBlocked(msg: string) {
  try {
    if (document.getElementById('pp-blk')) return;
    const d = document.createElement('div');
    d.id = 'pp-blk';
    d.setAttribute('style', 'position:fixed;inset:0;z-index:2147483647;background:#fff;display:flex;align-items:center;justify-content:center;padding:24px;text-align:center;font:600 17px/1.6 system-ui,sans-serif;color:#334155');
    d.textContent = msg || '🙏 माफ़ कीजिए, आपका एक्सेस अभी बंद है। किसी सवाल के लिए एडमिन से संपर्क करें।';
    document.body.appendChild(d);
    document.querySelectorAll('video').forEach((v) => { try { (v as HTMLVideoElement).pause(); } catch {} });
  } catch {}
}
function hello(): Promise<void> {
  if (helloP) return helloP;
  helloP = send('/api/v2/u/hello', { u: readUid() || undefined }).then((d) => {
    if (d && d.ok && d.u) {
      uid = d.u;
      saveUid(d.u);
      try { localStorage.setItem('pp_id', d.id); } catch {}
      if (d.b) showBlocked(d.m);
    } else helloP = null;
  });
  return helloP;
}

// ---- watch time: wall-clock seconds while a lecture is really playing ----
type St = { item: string; acc: number; last: number; playing: boolean; first: boolean; sentAt: number };
const states = new Map<HTMLVideoElement, St>();
const itemOf = (v: HTMLVideoElement) => {
  const m = String(v.currentSrc || v.src || '').match(/\/api\/media\/f?stream\/([^/?#]+)/);
  return m ? decodeURIComponent(m[1]) : '';
};
function tick(v: HTMLVideoElement, st: St) {
  const t = Date.now();
  if (st.playing && !v.paused && !v.ended && v.readyState >= 2) st.acc += Math.min(65, Math.max(0, (t - st.last) / 1000));
  st.last = t;
}
function beat(v: HTMLVideoElement, st: St, beacon = false, stopped = false) {
  if (!st.item) return;
  if (st.acc < 1 && !st.first) return;
  if (!uid) { hello(); return; }
  const s = Math.round(st.acc);
  const x: any = { i: st.item, s, p: Math.round(v.currentTime || 0), d: Math.round(isFinite(v.duration) ? v.duration : 0) };
  if (st.first) x.n = 1;
  if (stopped) x.x = 1;
  st.acc -= s;
  st.first = false;
  st.sentAt = Date.now();
  send('/api/v2/u/hb', { u: uid, ...x }, beacon).then((d) => {
    if (d && d.r) { helloP = null; uid = ''; try { localStorage.removeItem(K); } catch {} hello(); }
    if (d && d.b) showBlocked(d.m);
  });
}
function stateOf(v: HTMLVideoElement): St | null {
  const item = itemOf(v);
  if (!item) return null;
  let st = states.get(v);
  if (st && st.item !== item) { tick(v, st); beat(v, st, false, true); st = undefined; }
  if (!st) { st = { item, acc: 0, last: Date.now(), playing: false, first: true, sentAt: Date.now() }; states.set(v, st); }
  return st;
}
function onMedia(e: Event) {
  const v = e.target as HTMLVideoElement;
  if (!v || v.tagName !== 'VIDEO') return;
  try {
    const st = stateOf(v);
    if (!st) return;
    if (e.type === 'playing') { tick(v, st); st.playing = true; st.last = Date.now(); if (st.first) beat(v, st); }
    else { tick(v, st); st.playing = false; if (e.type === 'pause' || e.type === 'ended') beat(v, st, false, true); }
  } catch {}
}
function flushAll(beacon: boolean) {
  for (const [v, st] of states) {
    try { tick(v, st); beat(v, st, beacon, beacon); } catch {}
    if (!v.isConnected) states.delete(v);
  }
}
export function ppUid(): string {
  return uid || readUid();
}
export function ppTrackStart() {
  try {
    if ((window as any).__ppTrack) return;
    (window as any).__ppTrack = 1;
    for (const ev of ['playing', 'pause', 'waiting', 'ended', 'seeking', 'emptied']) document.addEventListener(ev, onMedia, true);
    window.setInterval(() => {
      for (const [v, st] of states) {
        try {
          tick(v, st);
          if (st.acc >= 1 && Date.now() - st.sentAt >= 20_000) beat(v, st);
          if (!v.isConnected) { beat(v, st, false, true); states.delete(v); }
        } catch {}
      }
    }, 5000);
    document.addEventListener('visibilitychange', () => { if (document.visibilityState !== 'visible') flushAll(true); });
    window.addEventListener('pagehide', () => flushAll(true));
    const go = () => hello();
    if ((window as any).requestIdleCallback) (window as any).requestIdleCallback(go, { timeout: 4000 });
    else window.setTimeout(go, 1500);
  } catch {}
}
