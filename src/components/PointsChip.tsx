import { useEffect, useRef, useState } from 'react';
import { getApiBase } from '../config';
import { ppUid } from '../pptrack';
import { onLive } from '../live';

// Top-right user chip: name + total points. Tap opens a small panel: points breakdown, today's stream time, progress to the next point.
type Me = { name: string; left: number; earned: number; daily: number; dailyMax: number; watchTodayS: number; watchPendingS: number; watchUnitS: number };
const fmt = (s: number) => { const m = Math.floor(Math.max(0, s) / 60); return m >= 60 ? `${Math.floor(m / 60)}h ${String(m % 60).padStart(2, '0')}m` : `${m} min`; };

const CSS = `
.pc{position:relative;margin-left:auto;font-family:inherit}
.pc-chip{display:flex;align-items:center;gap:8px;height:38px;padding:0 6px 0 12px;border-radius:999px;border:1px solid rgba(16,20,28,.08);background:#fff;box-shadow:0 6px 18px -10px rgba(16,20,28,.35);color:#10141c;font-size:13.5px;font-weight:600;cursor:pointer;max-width:200px;-webkit-tap-highlight-color:transparent}
.pc-chip:active{transform:scale(.97)}
.pc-nm{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:96px}
.pc-pt{min-width:28px;height:28px;padding:0 9px;border-radius:999px;display:grid;place-items:center;background:linear-gradient(145deg,var(--accent,#2F7BFF),color-mix(in srgb,var(--accent,#2F7BFF) 60%,#fff));color:#fff;font-weight:700;font-size:13px}
.pc-pop{position:absolute;right:0;top:46px;width:272px;padding:16px;border-radius:20px;background:#fff;border:1px solid rgba(16,20,28,.07);box-shadow:0 24px 50px -18px rgba(16,20,28,.4);z-index:60;color:#10141c;animation:pcIn .18s ease-out both}
@keyframes pcIn{from{opacity:0;transform:translateY(-6px) scale(.98)}to{opacity:1;transform:none}}
.pc-h{display:flex;align-items:baseline;justify-content:space-between}
.pc-n{font-weight:700;font-size:15px}
.pc-tot{font-size:30px;font-weight:800;letter-spacing:-.03em;line-height:1}
.pc-tot small{font-size:12px;font-weight:600;color:rgba(16,20,28,.5);margin-left:4px;letter-spacing:0}
.pc-rows{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin:14px 0}
.pc-r{padding:10px 12px;border-radius:14px;background:#f4f6fa}
.pc-r b{display:block;font-size:19px;font-weight:700}
.pc-r span{font-size:11.5px;color:rgba(16,20,28,.55);font-weight:500}
.pc-s{display:flex;justify-content:space-between;font-size:12.5px;color:rgba(16,20,28,.6);font-weight:500}
.pc-s b{color:#10141c;font-weight:700}
.pc-bar{height:7px;border-radius:99px;background:#e9edf4;margin:9px 0 7px;overflow:hidden}
.pc-bar i{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,var(--accent,#2F7BFF),color-mix(in srgb,var(--accent,#2F7BFF) 55%,#fff));transition:width .4s}
`;

export default function PointsChip({ name, onLogin }: { name: string; onLogin: () => void }) {
  const [me, setMe] = useState<Me | null>(null);
  const [open, setOpen] = useState(false);
  const box = useRef<HTMLDivElement>(null);
  const load = () => {
    const u = ppUid(); if (!u || !name) return;
    fetch(getApiBase() + '/api/dl/me?u=' + encodeURIComponent(u), { cache: 'no-store' }).then((r) => r.json()).then((d) => { if (d?.ok && d.registered !== false) setMe(d); }).catch(() => {});
  };
  useEffect(() => { if (!name) { setMe(null); return; } const t = window.setTimeout(load, 1200); const iv = window.setInterval(load, 3 * 60_000); const unlive = onLive('me', (d) => { if (d && typeof d.left === 'number') setMe(d); }); return () => { clearTimeout(t); clearInterval(iv); unlive(); }; }, [name]);
  useEffect(() => {
    if (!open) return;
    load(); const iv = window.setInterval(load, 30_000);
    const away = (e: MouseEvent | TouchEvent) => { if (box.current && !box.current.contains(e.target as Node)) setOpen(false); };
    document.addEventListener('mousedown', away); document.addEventListener('touchstart', away);
    return () => { clearInterval(iv); document.removeEventListener('mousedown', away); document.removeEventListener('touchstart', away); };
  }, [open]);
  if (!name) return (<div className="pc"><style>{CSS}</style><button type="button" className="pc-chip" style={{ paddingRight: 12 }} onClick={onLogin}>Login</button></div>);
  const unit = me?.watchUnitS || 3600, pend = Math.min(unit, me?.watchPendingS || 0);
  return (
    <div className="pc" ref={box}>
      <style>{CSS}</style>
      <button type="button" className="pc-chip" onClick={() => setOpen((o) => !o)} aria-expanded={open}>
        <span className="pc-nm">{name}</span>
        <span className="pc-pt">{me ? me.left : '·'}</span>
      </button>
      {open && (
        <div className="pc-pop" role="dialog">
          <div className="pc-h"><span className="pc-n">{me?.name || name}</span><span className="pc-tot">{me ? me.left : '-'}<small>points</small></span></div>
          <div className="pc-rows">
            <div className="pc-r"><b>{me ? me.earned : '-'}</b><span>Earned</span></div>
            <div className="pc-r"><b>{me ? me.daily : '-'}<span style={{ fontSize: 12 }}> / {me?.dailyMax ?? 5}</span></b><span>Daily · 12 AM</span></div>
          </div>
          <div className="pc-s"><span>Stream time today</span><b>{fmt(me?.watchTodayS || 0)}</b></div>
          <div className="pc-bar"><i style={{ width: Math.round((pend / unit) * 100) + '%' }} /></div>
          <div className="pc-s"><span>{Math.floor(pend / 60)} min / {unit >= 3600 ? Math.round(unit / 3600) + ' hr' : Math.round(unit / 60) + ' min'}</span><b>= 1 point</b></div>
        </div>
      )}
    </div>
  );
}
