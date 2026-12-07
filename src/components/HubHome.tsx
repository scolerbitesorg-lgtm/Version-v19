import { useEffect, useState } from 'react';
import { getApiBase } from '../config';
import { onLive } from '../live';

// Hub home: one premium card per hub (course / program). Each card opens its hub (subdomain, or /h/<slug> as fallback).
export function hubFromPath(): string | null {
  const m = typeof window !== 'undefined' ? window.location.pathname.match(/^\/h\/([a-z0-9-]{1,31})\/?$/i) : null;
  return m ? m[1].toLowerCase() : null;
}
export function isHubHome(): boolean {
  return typeof window !== 'undefined' && /^\/h\/?$/.test(window.location.pathname);
}

// Resolved once before the app starts: { at: 'root' } on the main hub host, { sub } on a hub subdomain; empty when hub hosting is off.
export type HubBoot = { at?: string; base?: string; sub?: string };
export async function hubBoot(): Promise<HubBoot> {
  try {
    const ctl = new AbortController(); const t = setTimeout(() => ctl.abort(), 2500);
    const r = await fetch(getApiBase() + '/api/v2/hubs', { signal: ctl.signal }); clearTimeout(t);
    const d = await r.json();
    return d && d.ok ? { at: d.at, base: d.base, sub: d.sub } : {};
  } catch { return {}; }
}
export const hubLink = (slug: string, base?: string) => (base ? `${window.location.protocol}//${slug}.${base}/` : '/h/' + encodeURIComponent(slug));

const CSS = `
.hh{--bg:#f6f7fb;--fg:#10141c;--mut:rgba(16,20,28,.58);min-height:100vh;background:radial-gradient(1100px 520px at 12% -8%,rgba(var(--ac),.14),transparent 60%),radial-gradient(900px 480px at 100% 0%,rgba(120,140,255,.10),transparent 55%),var(--bg);color:var(--fg);font-family:Inter,ui-sans-serif,system-ui,-apple-system,'Segoe UI',Roboto,sans-serif;-webkit-font-smoothing:antialiased;padding:max(28px,env(safe-area-inset-top)) 18px 56px}
.hh-in{max-width:760px;margin:0 auto}
.hh-top{display:flex;align-items:center;gap:12px;margin:6px 0 30px}
.hh-logo{width:44px;height:44px;border-radius:14px;display:grid;place-items:center;font-weight:800;font-size:17px;letter-spacing:.5px;color:#fff;background:linear-gradient(145deg,rgb(var(--ac)),rgba(var(--ac),.55));box-shadow:0 10px 30px -8px rgba(var(--ac),.65),inset 0 1px 0 rgba(255,255,255,.28)}
.hh-name{font-size:21px;font-weight:700;letter-spacing:-.02em}
.hh-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:16px}
.hh-card{position:relative;display:flex;flex-direction:column;justify-content:space-between;min-height:176px;padding:20px;border-radius:26px;text-decoration:none;color:var(--fg);overflow:hidden;isolation:isolate;
 background:linear-gradient(160deg,rgba(var(--c),.14),rgba(var(--c),.03) 60%),#fff;border:1px solid rgba(16,20,28,.07);box-shadow:0 14px 34px -22px rgba(16,20,28,.35),0 1px 2px rgba(16,20,28,.04);
 transition:transform .25s cubic-bezier(.2,.8,.2,1),border-color .25s,box-shadow .25s;animation:hhIn .55s cubic-bezier(.2,.8,.2,1) both;animation-delay:calc(var(--i)*70ms);-webkit-tap-highlight-color:transparent}
.hh-card::before{content:'';position:absolute;inset:-40% -20% auto auto;width:200px;height:200px;border-radius:50%;background:radial-gradient(circle,rgba(var(--c),.22),transparent 65%);z-index:-1;filter:blur(8px)}
.hh-card:hover{transform:translateY(-3px);border-color:rgba(var(--c),.55);box-shadow:0 26px 50px -22px rgba(var(--c),.55),inset 0 1px 0 rgba(255,255,255,.1)}
.hh-card:active{transform:scale(.975)}
.hh-ic{width:54px;height:54px;border-radius:17px;display:grid;place-items:center;font-size:27px;background:linear-gradient(145deg,rgba(var(--c),.95),rgba(var(--c2,var(--c)),.7));box-shadow:0 12px 26px -10px rgba(var(--c),.8),inset 0 1px 0 rgba(255,255,255,.35);overflow:hidden}
.hh-ic img{width:100%;height:100%;object-fit:cover}
.hh-bn{margin:-20px -20px 14px;height:96px;background-size:cover;background-position:center;border-bottom:1px solid rgba(16,20,28,.06)}
.hh-d{font-size:13px;line-height:1.4;color:var(--mut);margin-top:6px;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.hh-t{font-size:19px;font-weight:700;letter-spacing:-.015em;line-height:1.2;margin-top:22px}
.hh-row{display:flex;align-items:center;justify-content:space-between;margin-top:8px}
.hh-chip{font-size:12.5px;color:var(--mut);font-weight:500}
.hh-go{width:32px;height:32px;border-radius:50%;display:grid;place-items:center;background:rgba(16,20,28,.06);color:#10141c;transition:transform .25s,background .25s}
.hh-card:hover .hh-go{transform:translateX(3px);background:rgb(var(--c))}.hh-card:hover .hh-go svg{stroke:#fff}
.hh-sk{min-height:176px;border-radius:26px;background:linear-gradient(100deg,rgba(16,20,28,.04) 30%,rgba(16,20,28,.09) 50%,rgba(16,20,28,.04) 70%);background-size:200% 100%;animation:hhSk 1.3s linear infinite}
@keyframes hhIn{from{opacity:0;transform:translateY(14px) scale(.98)}to{opacity:1;transform:none}}
@keyframes hhSk{to{background-position:-200% 0}}
@media (prefers-reduced-motion:reduce){.hh-card,.hh-sk{animation:none}}
`;
const hexRgb = (h: string, d = '15,107,102') => { const m = /^#([0-9a-f]{6})$/i.exec(String(h || '')); return m ? `${parseInt(m[1].slice(0, 2), 16)},${parseInt(m[1].slice(2, 4), 16)},${parseInt(m[1].slice(4, 6), 16)}` : d; };
// distinct, tasteful fallbacks so hubs without an accent still look intentional
const PALETTE = ['#2F7BFF', '#16B38A', '#F2994A', '#B56CFF', '#F25C7A', '#22B8D9'];

export default function HubHome({ base }: { base?: string }) {
  const [data, setData] = useState<any>(null);
  const [err, setErr] = useState('');
  useEffect(() => {
    let off = false;
    const load = () =>
      fetch(getApiBase() + '/api/v2/hubs', { cache: 'no-cache' })
        .then((r) => r.json())
        .then((d) => { if (off) return; d && d.ok ? setData((p: any) => (p && JSON.stringify(p) === JSON.stringify(d) ? p : d)) : setErr('Load nahi hua'); })
        .catch(() => !off && setErr('Network error'));
    load();
    const unlive = onLive('cat', load);
    return () => { off = true; unlive(); };
  }, []);
  const name = String(data?.site?.name || '');
  const ac = hexRgb(data?.site?.accent || '#2F7BFF', '47,123,255');
  const hubs: any[] = data?.hubs || [];
  return (
    <div className="hh" style={{ ['--ac' as any]: ac }}>
      <style>{CSS}</style>
      <div className="hh-in">
        <div className="hh-top">
          {data ? <div className="hh-logo">R2</div> : <div className="hh-logo" style={{ background: 'rgba(16,20,28,.08)', boxShadow: 'none' }} />}
          {data ? <div className="hh-name">{name}</div> : <div style={{ width: 120, height: 18, borderRadius: 9, background: 'rgba(16,20,28,.08)' }} />}
        </div>
        {err && <p style={{ color: '#ff8a8a' }}>{err}</p>}
        <div className="hh-grid">
          {!data && !err && [0, 1].map((k) => <div key={k} className="hh-sk" />)}
          {hubs.map((h: any, i: number) => (
            <a key={h.slug} className="hh-card" href={hubLink(h.slug, base)}
              style={{ ['--c' as any]: hexRgb(h.accent, hexRgb(PALETTE[i % PALETTE.length])), ['--c2' as any]: hexRgb(h.accent2 || h.accent, hexRgb(PALETTE[i % PALETTE.length])), ['--i' as any]: i }}>
              <div>
                {h.banner && <div className="hh-bn" style={{ backgroundImage: `url(${JSON.stringify(h.banner.startsWith('/') ? getApiBase() + h.banner : h.banner)})` }} />}
                <div className="hh-ic">
                  {h.logo ? <img src={h.logo.startsWith('/') ? getApiBase() + h.logo : h.logo} alt="" /> : h.icon && /^https?:/i.test(h.icon) ? <img src={h.icon} alt="" /> : <span>{h.icon || '📚'}</span>}
                </div>
              </div>
              <div>
                <div className="hh-t">{h.title}</div>
                {h.desc && <div className="hh-d">{h.desc}</div>}
                <div className="hh-row">
                  {typeof h.n === "number" && <span className="hh-chip">{h.n} videos</span>}
                  <span className="hh-go" aria-hidden="true"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="#10141c" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round"><path d="M5 12h14M13 6l6 6-6 6" /></svg></span>
                </div>
              </div>
            </a>
          ))}
        </div>
      </div>
    </div>
  );
}
