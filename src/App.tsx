import React, { useState, useEffect, useMemo, useRef, useCallback } from 'react';
import { hubFromPath } from './components/HubHome';
import { createPortal } from 'react-dom';
import { ppUid } from './pptrack';
import { onLive } from './live';
import PointsChip from './components/PointsChip';

import {
  apiUrl,
  getApiBase,
  getDefaultLogoText,
  getDefaultLogoUrl,
  getDefaultSiteName,
} from './config';

// Backend base URL: '' = same origin. Set VITE_API_BASE_URL (or window.__APP_CONFIG__.apiBaseUrl) for split frontend/backend deployments.

interface VideoItem {
  id: string;
  st?: string;
  t: string;
  d: string;
  courseName?: string;
  subjectName?: string;
  topicName?: string;
}

interface PdfItem {
  id: string;
  t: string;
  courseName?: string;
  subjectName?: string;
  topicName?: string;
}

interface TopicItem {
  id: string;
  name: string;
  videos: VideoItem[];
  pdfs: PdfItem[];
}

interface SubjectItem {
  id: string;
  name: string;
  code: string;
  color: string;
  topics: TopicItem[];
}

interface CourseItem {
  id: string;
  name: string;
  code: string;
  color: string;
  bannerUrl?: string;
  subjects: SubjectItem[];
}

interface SiteConfig {
  appName: string;
  logoText: string;
  logoUrl: string;
  accentColor: string;
  pdfEnabled: boolean;
  forceJoinEnabled: boolean;
  forceJoinChannelUrl: string;
  forceJoinChannelName: string;
  forceJoinMessage: string;
  announcementEnabled: boolean;
  announcementText: string;
  maintenanceMode: boolean;
  maintenanceMessage: string;
  watermarkText: string;
  allowSpeedControl: boolean;
  customCourses: Array<{
    id: string;
    name: string;
    code: string;
    color: string;
    bannerUrl?: string;
  }>;
}

interface CatalogLecture {
  id: string;
  st?: string;
  courseId: string;
  subjectId: string;
  topicId: string;
  title: string;
  duration: string;
  durationSeconds: number;
  orderIndex: number;
}

interface CatalogPdf {
  id: string;
  courseId: string;
  subjectId: string;
  topicId: string;
  title: string;
  orderIndex: number;
}

const DEFAULT_COURSE_BANNERS: Record<string, string> = {
  'SSC CGL':
    'https://images.unsplash.com/photo-1434030216411-0b793f4b4173?auto=format&fit=crop&w=900&q=80',
  'Railway RRB NTPC':
    'https://images.unsplash.com/photo-1474487548417-781cb71495f3?auto=format&fit=crop&w=900&q=80',
  'Banking IBPS PO':
    'https://images.unsplash.com/photo-1554224155-6726b3ff858f?auto=format&fit=crop&w=900&q=80',
  'NDA / NA':
    'https://images.unsplash.com/photo-1508614589041-895b88991e3e?auto=format&fit=crop&w=900&q=80',
  'UP Police Constable':
    'https://images.unsplash.com/photo-1450101499163-c8848c66ca85?auto=format&fit=crop&w=900&q=80',
};


type ViewRoute =
  | { view: 'home' }
  | { view: 'course'; cId: string }
  | { view: 'subject'; cId: string; sId: string }
  | { view: 'topic'; cId: string; sId: string; tId: string; tab?: 'videos' | 'pdfs' }
  | { view: 'player'; cId: string; sId: string; tId: string; vId: string }
  | { view: 'pdf'; cId: string; sId: string; tId: string; pId: string };

/**
 * Load PDF.js once from CDN for Non-Downloadable Canvas Rendering
 */
let pdfJsLoadPromise: Promise<any> | null = null;
function loadPdfJsLibrary(): Promise<any> {
  if ((window as any).pdfjsLib) {
    return Promise.resolve((window as any).pdfjsLib);
  }
  if (pdfJsLoadPromise) return pdfJsLoadPromise;

  pdfJsLoadPromise = new Promise((resolve, reject) => {
    const script = document.createElement('script');
    script.src = 'https://cdnjs.cloudflare.com/ajax/libs/pdf.js/3.11.174/pdf.min.js';
    script.async = true;
    script.onload = () => {
      const lib = (window as any).pdfjsLib;
      if (lib) {
        lib.GlobalWorkerOptions.workerSrc =
          'https://cdnjs.cloudflare.com/ajax/libs/pdf.js/3.11.174/pdf.worker.min.js';
        resolve(lib);
      } else {
        reject(new Error('PDF engine failed to initialize'));
      }
    };
    script.onerror = () => reject(new Error('Failed to load PDF engine'));
    document.head.appendChild(script);
  });

  return pdfJsLoadPromise;
}


/**
 * Video start-up helpers.
 *
 * Measured on throttled 4G (Oct 30): fetching the first MBs of a lecture in the background
 * did NOT help — the <video> element could not reuse those bytes from the HTTP cache, so the
 * 2.5–4 MB MP4 header was downloaded twice at the same time and the tapped video started
 * later (10.2 s instead of ~6 s at 4 Mbps). So the browser now downloads nothing in the
 * background: list render / hover / touch only ask the SERVER to warm its own cache
 * (a tiny POST, no video bytes over the user's mobile data), and the player gets the
 * whole connection to itself.
 */
const ppPrewarmed = new Map<string, number>();

function ppPrewarmServer(id: string) {
  try {
    const last = ppPrewarmed.get(id) || 0;
    if (Date.now() - last < 60_000) return;
    ppPrewarmed.set(id, Date.now());
    fetch(`${getApiBase()}/api/media/prewarm/${encodeURIComponent(id)}`, {
      method: 'POST',
      headers: { 'X-PP-Shield': 'pp-web-v3' },
      keepalive: true,
    }).catch(() => {});
  } catch {
    // ignore
  }
}

/**
 * Stream-link mint started the moment a lecture is tapped (in parallel with loading its page),
 * so the player does not wait for a second round trip. '' = server busy / offline.
 */
const ppTicketCache = new Map<string, { p: Promise<string>; at: number }>();
function ppMintTicket(id: string, fresh = false): Promise<string> {
  const c = ppTicketCache.get(id);
  if (!fresh && c && Date.now() - c.at < 180_000) return c.p;
  const p = fetch(getApiBase() + '/api/media/session', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-PP-Shield': 'pp-web-v3' },
    body: JSON.stringify({ mediaId: id }),
  })
    .then((r) => r.json())
    .then((d) => (d?.ok && d.st ? String(d.st) : ''))
    .catch(() => '');
  ppTicketCache.set(id, { p, at: Date.now() });
  p.then((st) => {
    if (!st && ppTicketCache.get(id)?.p === p) ppTicketCache.delete(id);
  });
  return p;
}
const PP_BUSY_TEXT = 'Server busy hai — 10 sec me dobara try karein';

/** Server-side warm-up only (kept under the old name so call sites stay the same). */
function prefetchVideoHead(id?: string, _st?: string, _urgent = false) {
  if (!id) return;
  ppPrewarmServer(id);
}

/** Warms the server cache for the first lectures of a list (no download on the phone). */
function PrefetchTopVideos({ videos }: { videos: Array<{ id: string; st?: string }> }) {
  useEffect(() => {
    const t = window.setTimeout(() => {
      videos.slice(0, 2).forEach((v) => prefetchVideoHead(v.id, v.st));
    }, 300);
    return () => window.clearTimeout(t);
  }, [videos]);
  return null;
}


/**
 * Fast-start stream: same video, served by the server as fragmented MP4, so the phone needs
 * ~0.3–0.5 MB before the first frame instead of the 2.5–4 MB MP4 header. Used where the
 * browser plays fragmented MP4 natively (Chrome/Android/Firefox); Safari/iOS keeps the classic
 * stream. If it ever errors, the player falls back to the classic stream automatically.
 */
const PP_FAST_START = (() => {
  try {
    // ON by default for Chrome/Android/Firefox: on a real phone over 4G the classic stream
    // must download the whole ~4 MB MP4 header (moov) before the first frame (~16 s at 2 Mbps),
    // the fast-start stream needs ~0.1–0.5 MB. ?fast=0 turns it off for this browser, ?fast=1 back on.
    // iPhone/iPad keep the classic stream.
    const q = new URLSearchParams(window.location.search).get('fast');
    if (q === '0') localStorage.setItem('pp_fast_start', '0');
    if (q === '1') localStorage.removeItem('pp_fast_start');
    if (localStorage.getItem('pp_fast_start') === '0') return false;
    const ua = navigator.userAgent || '';
    if (/iPhone|iPad|iPod/i.test(ua)) return false;
    return /Chrome|Chromium|Android|Firefox|CriOS|SamsungBrowser/i.test(ua);
  } catch {
    return false;
  }
})();

function ppVideoUrl(id: string, st: string, classic = false, extra = '') {
  const kind = PP_FAST_START && !classic ? 'fstream' : 'stream';
  return `${getApiBase()}/api/media/${kind}/${encodeURIComponent(id)}?st=${encodeURIComponent(st)}${extra}`;
}

function ppPosterDataUrl(title: string, brandName?: string): string {
  const brand = String(brandName || getDefaultSiteName())
    .replace(/[<>&"']/g, ' ')
    .slice(0, 60);
  const safe = String(title || brand)
    .replace(/[<>&"']/g, ' ')
    .slice(0, 60);
  const svg =
    `<svg xmlns="http://www.w3.org/2000/svg" width="1280" height="720" viewBox="0 0 1280 720">` +
    `<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#1e1b4b"/><stop offset="1" stop-color="#0f172a"/></linearGradient></defs>` +
    `<rect width="1280" height="720" fill="url(#g)"/>` +
    `<circle cx="640" cy="300" r="70" fill="rgba(255,255,255,0.12)"/>` +
    `<polygon points="615,260 615,340 685,300" fill="#ffffff"/>` +
    `<text x="640" y="450" font-family="Arial, sans-serif" font-size="40" font-weight="700" fill="#ffffff" text-anchor="middle">${safe}</text>` +
    `<text x="640" y="505" font-family="Arial, sans-serif" font-size="26" fill="#a5b4fc" text-anchor="middle">${brand}</text>` +
    `</svg>`;
  return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg)}`;
}

/**
 * Protected Video Player (Large Theatre Native Player + Universal Fullscreen + Zero-Stutter Stream)
 */
function ProtectedVideoPlayer({
  videoId,
  streamTicket,
  watermarkText,
  allowSpeedControl,
  title,
  posterUrl,
  brandName,
  nextVideo,
}: {
  videoId: string;
  streamTicket?: string;
  watermarkText: string;
  allowSpeedControl: boolean;
  title?: string;
  posterUrl?: string;
  brandName?: string;
  nextVideo?: { id: string; st?: string } | null;
}) {
  const playerBoxRef = useRef<HTMLDivElement | null>(null);
  const videoRef = useRef<HTMLVideoElement | null>(null);
  const activeVideoIdRef = useRef<string>('');
  const retryCountRef = useRef<number>(0);

  const [streamSrc, setStreamSrc] = useState<string>(() =>
    streamTicket ? ppVideoUrl(videoId, streamTicket) : ''
  );
  const [isBuffering, setIsBuffering] = useState<boolean>(true);
  const [busy, setBusy] = useState<boolean>(false);
  const [busyTry, setBusyTry] = useState<number>(0);
  const [isFullscreen, setIsFullscreen] = useState<boolean>(false);

  // Quota-gated download (name-only login): tap Download → name once → browser download from the download node.
  const [dlOpen, setDlOpen] = useState<boolean>(false);
  const [dlName, setDlName] = useState<string>(() => { try { return localStorage.getItem('pp_dl_name') || ''; } catch { return ''; } });
  const [dlNameInput, setDlNameInput] = useState<string>('');
  const [dlBusy, setDlBusy] = useState<boolean>(false);
  const [dlErr, setDlErr] = useState<string>('');
  const [dlMsg, setDlMsg] = useState<string>('');
  const grantDownload = async (name: string) => {
    const u = ppUid();
    if (!u) { setDlErr('Page refresh karke dobara try karein.'); return; }
    setDlBusy(true); setDlErr('');
    try {
      const r = await fetch(getApiBase() + '/api/dl/grant', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-PP-Shield': 'pp-web-v3' },
        body: JSON.stringify({ u, mediaId: videoId }),
      }).then((x) => x.json()).catch(() => null);
      if (r?.ok && r.url) {
        window.open(String(r.url), '_blank', 'noopener');
        setDlOpen(false);
        setDlMsg(`⬇️ Download shuru ho gaya — ${Math.max(0, Number(r.left) || 0)} downloads bache`);
        setTimeout(() => setDlMsg(''), 6000);
      } else if (r?.error === 'need_register') {
        setDlName(''); setDlErr('Pehle apna naam likhein.');
      } else if (r?.error === 'blocked') {
        setDlErr('Ye account block hai. Admin se baat karein.');
      } else {
        setDlErr('Free downloads khatam ho gaye. Admin se limit badhwa sakte hain.');
      }
    } finally { setDlBusy(false); }
  };
  // Backup path: the bot delivers the video into Telegram. The credit is taken by the bot only when it delivers.
  const dlNameRef = useRef(dlName); dlNameRef.current = dlName;
  const tgDownloadRef = useRef<() => Promise<void>>(async () => {});
  const tgDownload = async () => {
    const u = ppUid();
    if (!u) { setDlOpen(true); setDlErr('Page refresh karke dobara try karein.'); return; }
    setDlBusy(true); setDlOpen(true); setDlErr('');
    try {
      const r = await fetch(getApiBase() + '/api/dl/tg-start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-PP-Shield': 'pp-web-v3' },
        body: JSON.stringify({ u, mediaId: videoId }),
      }).then((x) => x.json()).catch(() => null);
      if (r?.ok && r.link) {
        setDlOpen(false);
        const w = window.open(String(r.link), '_blank', 'noopener');
        if (!w) window.location.href = String(r.link); // popup blocked after the async call: go there directly
        setDlMsg('✈️ Telegram khul raha hai — bot me Start dabayein');
        setTimeout(() => setDlMsg(''), 8000);
      } else if (r?.error === 'need_register') { setDlName(''); setDlOpen(true); setDlErr('Pehle apna naam likhein.'); }
      else if (r?.error === 'blocked') { setDlOpen(true); setDlErr('Ye account block hai. Admin se baat karein.'); }
      else if (r?.error === 'no_credits') { setDlOpen(true); setDlErr('Free downloads khatam ho gaye. Admin se limit badhwa sakte hain.'); }
      else if (r?.error === 'tg_off') { setDlOpen(true); setDlErr('Telegram download abhi chalu nahi hai. Thodi der baad try karein.'); }
      else { setDlOpen(true); setDlErr('Abhi Telegram link nahi ban paya — dobara try karein.'); }
    } finally { setDlBusy(false); }
  };
  tgDownloadRef.current = tgDownload;
  useEffect(() => {
    const on = (e: any) => { if (!e?.detail?.id || e.detail.id === videoId) { setDlOpen(true); setDlErr(''); if (dlNameRef.current) void tgDownloadRef.current(); else setDlOpen(true); } };
    window.addEventListener('pp-dl-open', on);
    return () => window.removeEventListener('pp-dl-open', on);
  }, [videoId]);
  // The "new page": full-screen, with browser Back support.
  useEffect(() => {
    if (!dlOpen) return;
    window.history.pushState({ ...(window.history.state || {}), ppDlPage: true }, '');
    const onPop = () => setDlOpen(false);
    window.addEventListener('popstate', onPop);
    return () => window.removeEventListener('popstate', onPop);
  }, [dlOpen]);
  const registerThen = async (go: (name: string) => Promise<void>) => {
    let name = dlName;
    if (!name) {
      const v = dlNameInput.trim().replace(/\s+/g, ' ');
      if (v.length < 2) { setDlErr('Naam kam se kam 2 akshar ka ho.'); return; }
      setDlBusy(true); setDlErr('');
      const rr = await ppRegisterName(v);
      setDlBusy(false);
      if (!rr.ok) { setDlErr(rr.msg); return; }
      name = v;
      try { localStorage.setItem('pp_dl_name', v); } catch {}
      setDlName(v);
    }
    await go(name);
  };
  const poster = useMemo(() => posterUrl || ppPosterDataUrl(title || '', brandName), [posterUrl, title, brandName]);

  // Server-side warm-up of the first chunks for this lecture (cheap, no extra download for the user)
  useEffect(() => {
    if (videoId) ppPrewarmServer(videoId);
  }, [videoId]);

  useEffect(() => {
    // Never reset streamSrc if we are already playing the exact same videoId!
    if (activeVideoIdRef.current === videoId && streamSrc) {
      return;
    }
    activeVideoIdRef.current = videoId;
    retryCountRef.current = 0;
    setIsBuffering(true);

    if (streamTicket) {
      setStreamSrc(ppVideoUrl(videoId, streamTicket));
      return;
    }

    let cancelled = false;
    let retryTimer: any = null;
    setStreamSrc('');

    (async () => {
      const st = await ppMintTicket(videoId);
      ppTicketCache.delete(videoId);
      if (cancelled) return;
      if (st) {
        setBusy(false);
        setStreamSrc(ppVideoUrl(videoId, st));
      } else {
        // server full or network hiccup: say so and try again by itself in 10 s
        setBusy(true);
        retryTimer = setTimeout(() => {
          activeVideoIdRef.current = '';
          setBusyTry((n) => n + 1);
        }, 10_000);
      }
    })();

    return () => {
      cancelled = true;
      if (retryTimer) clearTimeout(retryTimer);
    };
  }, [videoId, streamTicket, busyTry]);

  // Keep the stream link alive while this lecture is open: the link is short-lived (minutes), so the
  // player quietly renews it on the server (same URL → no reload, no stall, seeking keeps working).
  // If the server no longer knows it (restart, phone asleep for long), a fresh link is swapped in at
  // the same position.
  useEffect(() => {
    if (!streamSrc) return;
    const m = streamSrc.match(/[?&]st=([^&]+)/);
    const st = m ? decodeURIComponent(m[1]) : '';
    if (!st) return;
    let stop = false;
    let timer: any = null;
    let validUntil = Number(st.split('.')[0]) || 0;
    const swapFresh = async () => {
      try {
        const res = await fetch(getApiBase() + '/api/media/session', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-PP-Shield': 'pp-web-v3' },
          body: JSON.stringify({ mediaId: videoId }),
        });
        const data = await res.json();
        if (stop || !data?.ok || !data.st) return;
        const v = videoRef.current;
        const pos = v?.currentTime || 0;
        const wasPlaying = v ? !v.paused : true;
        const fresh = streamSrc.replace(/([?&]st=)[^&]+/, '$1' + encodeURIComponent(data.st));
        setStreamSrc(fresh);
        setTimeout(() => {
          const vv = videoRef.current;
          if (!vv) return;
          if (pos > 0) vv.currentTime = pos;
          if (wasPlaying) vv.play().catch(() => {});
        }, 250);
      } catch {
        // offline: the error handler takes over on the next request
      }
    };
    const renew = async () => {
      if (stop) return;
      try {
        const res = await fetch(getApiBase() + '/api/media/session/renew', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-PP-Shield': 'pp-web-v3' },
          body: JSON.stringify({ mediaId: videoId, st }),
        });
        const data = await res.json().catch(() => null);
        if (stop) return;
        if (data?.ok && data.until) validUntil = Number(data.until) || validUntil;
        else if (data && data.ok === false && res.status !== 429) {
          await swapFresh();
          return;
        }
      } catch {
        // ignore; try again soon
      }
      schedule();
    };
    const schedule = () => {
      if (stop) return;
      const left = validUntil - Date.now() / 1000;
      const ms = Math.max(15000, Math.min(240000, left * 400)); // at ~40% of the time left, ≤ 4 min
      timer = setTimeout(renew, ms);
    };
    const onVisible = () => {
      if (document.visibilityState === 'visible') {
        if (timer) clearTimeout(timer);
        renew();
      }
    };
    schedule();
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      stop = true;
      if (timer) clearTimeout(timer);
      document.removeEventListener('visibilitychange', onVisible);
    };
  }, [streamSrc, videoId]);

  const [isCssFs, setIsCssFs] = useState(false);

  useEffect(() => {
    const vid = videoRef.current as any;

    const lockLandscape = () => {
      try {
        const orient = (screen as any)?.orientation;
        if (orient?.lock) {
          orient.lock('landscape').catch(() => {
            orient.lock('landscape-primary').catch(() => {});
          });
        }
      } catch {
        // ignore on unsupported browsers
      }
    };

    const unlockOrientation = () => {
      try {
        (screen.orientation as any)?.unlock?.();
      } catch {
        // ignore
      }
    };

    const handleFsChange = () => {
      const fsEl =
        document.fullscreenElement ||
        (document as any).webkitFullscreenElement ||
        null;
      if (!fsEl) {
        setIsFullscreen(false);
        setIsCssFs(false);
        unlockOrientation();
      } else {
        setIsFullscreen(true);
        setIsCssFs(false);
        lockLandscape();
      }
    };

    const handleWebkitBeginFs = () => {
      setIsFullscreen(true);
      setIsCssFs(false);
      lockLandscape();
    };

    const handleWebkitEndFs = () => {
      setIsFullscreen(false);
      setIsCssFs(false);
      unlockOrientation();
    };

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setIsFullscreen(false);
        setIsCssFs(false);
        unlockOrientation();
      }
    };

    const handlePopState = () => {
      setIsFullscreen(false);
      setIsCssFs(false);
      unlockOrientation();
    };

    document.addEventListener('fullscreenchange', handleFsChange);
    document.addEventListener('webkitfullscreenchange', handleFsChange);
    vid?.addEventListener?.('webkitbeginfullscreen', handleWebkitBeginFs);
    vid?.addEventListener?.('webkitendfullscreen', handleWebkitEndFs);
    window.addEventListener('keydown', handleKeyDown);
    window.addEventListener('popstate', handlePopState);
    return () => {
      document.removeEventListener('fullscreenchange', handleFsChange);
      document.removeEventListener('webkitfullscreenchange', handleFsChange);
      vid?.removeEventListener?.('webkitbeginfullscreen', handleWebkitBeginFs);
      vid?.removeEventListener?.('webkitendfullscreen', handleWebkitEndFs);
      window.removeEventListener('keydown', handleKeyDown);
      window.removeEventListener('popstate', handlePopState);
    };
  }, [streamSrc]);

  const toggleFullscreen = async () => {
    const vid = videoRef.current as any;
    const nativeFsEl =
      document.fullscreenElement || (document as any).webkitFullscreenElement;

    if (isFullscreen || isCssFs || nativeFsEl || vid?.webkitDisplayingFullscreen) {
      setIsFullscreen(false);
      setIsCssFs(false);
      if (isCssFs) {
        try {
          if (window.history.state?.ppFs) window.history.back(); // drop the fullscreen history entry
        } catch {
          // ignore
        }
      }
      if (nativeFsEl) {
        try {
          if (document.exitFullscreen) {
            await document.exitFullscreen();
          } else if ((document as any).webkitExitFullscreen) {
            (document as any).webkitExitFullscreen();
          }
        } catch {
          // ignore
        }
      } else if (vid?.webkitExitFullscreen) {
        try {
          vid.webkitExitFullscreen();
        } catch {
          // ignore
        }
      }
      try {
        (screen.orientation as any)?.unlock?.();
      } catch {
        // ignore
      }
      return;
    }

    let enteredNative = false;

    // 1. Always enter fullscreen directly on the <video> element so mobile browsers switch to true sideways landscape player (like Screenshot 2)
    try {
      if (vid?.requestFullscreen) {
        await vid.requestFullscreen({ navigationUI: 'hide' } as any);
        enteredNative = true;
      } else if (vid?.webkitEnterFullscreen) {
        vid.webkitEnterFullscreen();
        enteredNative = true;
      } else if (vid?.webkitRequestFullscreen) {
        vid.webkitRequestFullscreen();
        enteredNative = true;
      }
    } catch {
      enteredNative = false;
    }

    // 2. Lock orientation to sideways landscape
    try {
      const orient = (screen as any)?.orientation;
      if (orient?.lock) {
        await orient.lock('landscape').catch(() =>
          orient.lock('landscape-primary')
        );
      }
    } catch {
      // ignore if browser blocks orientation lock
    }

    // 3. If native <video> fullscreen was blocked by an iframe/WebView, use rotated landscape CSS fullscreen
    if (!enteredNative) {
      setIsFullscreen(true);
      setIsCssFs(true);
      try {
        const hs = window.history.state || {};
        window.history.pushState({ ...hs, ppFs: true, ppIdx: (Number(hs.ppIdx) || 0) + 1 }, '');
      } catch {
        // ignore
      }
    }
  };

  const handleVideoError = async () => {
    // Fast-start stream failed for any reason → same ticket on the classic stream, same position
    if (streamSrc.includes('/api/media/fstream/')) {
      const savedPos = videoRef.current?.currentTime || 0;
      setStreamSrc(streamSrc.replace('/api/media/fstream/', '/api/media/stream/'));
      setTimeout(() => {
        if (videoRef.current) {
          if (savedPos > 0) videoRef.current.currentTime = savedPos;
          videoRef.current.play().catch(() => {});
        }
      }, 250);
      return;
    }
    if (retryCountRef.current >= 2) {
      // still failing (server busy?): tell the viewer and retry by itself in 10 s at the same position
      const pos = videoRef.current?.currentTime || 0;
      setBusy(true);
      setIsBuffering(true);
      const again = async () => {
        if (activeVideoIdRef.current !== videoId) return;
        const st = await ppMintTicket(videoId, true);
        ppTicketCache.delete(videoId);
        if (!st) {
          setTimeout(again, 10_000);
          return;
        }
        retryCountRef.current = 0;
        setBusy(false);
        setStreamSrc(ppVideoUrl(videoId, st, true, `&r=${Date.now() % 1000}`));
        setTimeout(() => {
          if (videoRef.current) {
            if (pos > 0) videoRef.current.currentTime = pos;
            videoRef.current.play().catch(() => {});
          }
        }, 250);
      };
      setTimeout(again, 10_000);
      return;
    }
    retryCountRef.current += 1;
    const savedTime = videoRef.current?.currentTime || 0;
    try {
      const res = await fetch(getApiBase() + '/api/media/session', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-PP-Shield': 'pp-web-v3',
        },
        body: JSON.stringify({ mediaId: videoId }),
      });
      const data = await res.json();
      if (data?.ok && data.st) {
        const freshUrl = ppVideoUrl(videoId, data.st, true, `&r=${retryCountRef.current}`);
        setStreamSrc(freshUrl);
        setTimeout(() => {
          if (videoRef.current && savedTime > 0) {
            videoRef.current.currentTime = savedTime;
            videoRef.current.play().catch(() => {});
          }
        }, 250);
      }
    } catch {
      setIsBuffering(false);
    }
  };

  return (
    <div
      ref={playerBoxRef}
      className={`pp-player-box ${isCssFs ? 'is-fullscreen' : ''}`}
      onContextMenu={(e) => e.preventDefault()}
    >
      <div className="pp-screen" onDoubleClick={toggleFullscreen}>
        {!isFullscreen && !isCssFs && (
          <button
            type="button"
            className="pp-fs-floating-btn"
            onClick={toggleFullscreen}
            title="Full Screen"
          >
            <span>⛶</span>
            <span>Full Screen</span>
          </button>
        )}
        {dlMsg && <div className="pp-dl-msg">{dlMsg}</div>}
        {dlOpen && createPortal(
          <div className="pp-dl-page" onContextMenu={(e) => e.stopPropagation()}>
            <div className="pp-dl-page-head">
              <button type="button" className="pp-dl-page-back" onClick={() => { setDlOpen(false); try { window.history.back(); } catch {} }}>← Wapas</button>
              <div className="pp-dl-page-brand">{brandName || ''}</div>
            </div>
            <div className="pp-dl-page-body">
              <div className="pp-dl-page-kicker">⬇️ Video Download</div>
              <h2 className="pp-dl-page-title">{title || 'Video'}</h2>
              {!dlName && (
                <>
                  <div className="pp-dl-modal-sub">Apna naam likhein (ek baar). Yehi aapka login hai, sirf download ke liye.</div>
                  <input className="pp-dl-modal-input" placeholder="Apna naam" value={dlNameInput} maxLength={30} onChange={(e) => setDlNameInput(e.target.value)} />
                </>
              )}
              {dlName && <div className="pp-dl-modal-sub">Hello <b>{dlName}</b> — video Telegram bot se milega. Free limit me 1 gina jata hai jab video pahunch jata hai.</div>}
              {dlErr && <div className="pp-dl-modal-err">{dlErr}</div>}
              {PP_WEB_DIRECT && (
                <button type="button" className="pp-dl-modal-btn" disabled={dlBusy} onClick={() => void registerThen((n) => grantDownload(n))}>
                  {dlBusy ? 'Ek second…' : '⬇️ Seedha download karein'}
                </button>
              )}
              <button type="button" className="pp-dl-modal-btn pp-dl-tg-btn" disabled={dlBusy} onClick={() => void registerThen(() => tgDownload())}>
                {dlBusy ? 'Ek second…' : '✈️ Telegram me download karein'}
              </button>
              <div className="pp-dl-page-note">Bot aapko video chat me bhej dega. Bot me Start dabayein.</div>
            </div>
          </div>,
          document.body
        )}

        {watermarkText && <div className="pp-watermark">{watermarkText}</div>}

        {streamSrc ? (
          <>
            <video
              ref={videoRef}
              key={videoId}
              src={streamSrc}
              controls
              controlsList={
                allowSpeedControl
                  ? 'nodownload noremoteplayback'
                  : 'nodownload noplaybackrate noremoteplayback'
              }
              disablePictureInPicture
              disableRemotePlayback
              autoPlay
              playsInline
              preload="auto"
              poster={poster}
              onLoadStart={() => setIsBuffering(true)}
              onWaiting={() => setIsBuffering(true)}
              onCanPlay={() => setIsBuffering(false)}
              onPlaying={() => {
                setIsBuffering(false);
                setBusy(false);
                retryCountRef.current = 0;
                if (nextVideo) prefetchVideoHead(nextVideo.id, nextVideo.st);
              }}
              onLoadedData={() => setIsBuffering(false)}
              onError={handleVideoError}
              onContextMenu={(e) => e.preventDefault()}
              className="pp-video-el"
            />
            {(isBuffering || busy) && (
              <div className="pp-loader-overlay">
                <div className="pp-spinner" />
                {busy && <div className="pp-busy-msg">{PP_BUSY_TEXT}</div>}
              </div>
            )}
          </>
        ) : (
          <div className="pp-loader-overlay">
            <div className="pp-spinner" />
            {busy && <div className="pp-busy-msg">{PP_BUSY_TEXT}</div>}
          </div>
        )}
      </div>
    </div>
  );
}

/**
 * In-Web Non-Downloadable PDF Canvas Viewer
 * - Fetches XOR-scrambled binary bytes via custom JS header
 * - Unscrambles in memory and renders each page onto <canvas>
 * - Zero browser PDF toolbar, zero download button, zero print/save capability
 */
function ProtectedPdfCanvasViewer({
  pdfId,
  watermarkText,
}: {
  pdfId: string;
  watermarkText: string;
}) {
  const [numPages, setNumPages] = useState<number>(0);
  const [scale, setScale] = useState<number>(1.25);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);
  const pdfDocRef = useRef<any>(null);
  const canvasRefs = useRef<Map<number, HTMLCanvasElement>>(new Map());
  const viewerBoxRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError(null);
    setNumPages(0);
    pdfDocRef.current = null;

    (async () => {
      try {
        // 1. Get short-lived stream ticket
        const sessRes = await fetch(getApiBase() + '/api/media/session', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'X-PP-Shield': 'pp-web-v3',
          },
          body: JSON.stringify({ mediaId: pdfId }),
        });
        const sessData = await sessRes.json();
        if (!sessData?.ok || !sessData.st) {
          throw new Error('Failed to authorize protected PDF session');
        }

        // 2. Fetch XOR-scrambled PDF bytes & load PDF.js in parallel
        const [pdfResp, pdfjsLib] = await Promise.all([
          fetch(
            `${getApiBase()}/api/media/pdf-stream/${encodeURIComponent(pdfId)}?st=${encodeURIComponent(
              sessData.st
            )}`,
            {
              headers: {
                'X-PP-PDF-Shield': 'pp-canvas-v3',
              },
            }
          ),
          loadPdfJsLibrary(),
        ]);

        if (!pdfResp.ok) {
          throw new Error('Protected PDF stream could not be loaded');
        }

        const scrambledBuffer = await pdfResp.arrayBuffer();
        const bytes = new Uint8Array(scrambledBuffer);

        // Unscramble XOR 0x5A in memory
        for (let i = 0; i < bytes.length; i++) {
          bytes[i] = bytes[i] ^ 0x5a;
        }

        const loadingTask = pdfjsLib.getDocument({ data: bytes });
        const pdfDoc = await loadingTask.promise;

        if (cancelled) return;
        pdfDocRef.current = pdfDoc;
        setNumPages(pdfDoc.numPages || 0);
        setLoading(false);
      } catch (err: any) {
        if (!cancelled) {
          setError(err?.message || 'Unable to load PDF notes.');
          setLoading(false);
        }
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [pdfId]);

  useEffect(() => {
    const pdfDoc = pdfDocRef.current;
    if (!pdfDoc || numPages === 0) return;

    let cancelled = false;

    const renderAllPages = async () => {
      for (let pageNum = 1; pageNum <= numPages; pageNum++) {
        if (cancelled) break;
        const canvas = canvasRefs.current.get(pageNum);
        if (!canvas) continue;
        try {
          const page = await pdfDoc.getPage(pageNum);
          const dpr = Math.min(window.devicePixelRatio || 1, 2);
          const viewport = page.getViewport({ scale: scale * dpr });
          const context = canvas.getContext('2d');
          if (!context) continue;

          canvas.width = viewport.width;
          canvas.height = viewport.height;
          canvas.style.width = `${Math.floor(viewport.width / dpr)}px`;
          canvas.style.height = `${Math.floor(viewport.height / dpr)}px`;

          await page.render({
            canvasContext: context,
            viewport,
          }).promise;
        } catch {
          // ignore single page render warning
        }
      }
    };

    renderAllPages();
    return () => {
      cancelled = true;
    };
  }, [numPages, scale]);

  const toggleFullscreen = () => {
    const box = viewerBoxRef.current;
    if (!box) return;
    if (!document.fullscreenElement) {
      box.requestFullscreen?.().catch(() => {});
    } else {
      document.exitFullscreen?.().catch(() => {});
    }
  };

  return (
    <div
      ref={viewerBoxRef}
      className="pp-pdf-viewer3d"
      onContextMenu={(e) => e.preventDefault()}
    >
      <div className="pp-pdf-toolbar">
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
          <button
            type="button"
            className="pp-btn3d"
            onClick={() => setScale((s) => Math.max(0.75, +(s - 0.2).toFixed(2)))}
          >
            −
          </button>
          <span style={{ fontFamily: 'var(--f-display)', fontWeight: 800, fontSize: 14 }}>
            {Math.round(scale * 100)}%
          </span>
          <button
            type="button"
            className="pp-btn3d"
            onClick={() => setScale((s) => Math.min(2.4, +(s + 0.2).toFixed(2)))}
          >
            +
          </button>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          {numPages > 0 && (
            <span style={{ fontFamily: 'var(--f-display)', fontWeight: 800, fontSize: 14 }}>
              {numPages} {numPages === 1 ? 'Page' : 'Pages'}
            </span>
          )}
          <button type="button" className="pp-btn3d" onClick={toggleFullscreen}>
            ⛶
          </button>
        </div>
      </div>

      <div className="pp-pdf-canvas-list">
        {loading && (
          <div className="pp-empty3d" style={{ margin: 20 }}>
            <div className="pp-spinner" style={{ margin: '0 auto 12px' }} />
            <div>Loading Protected PDF Notes...</div>
          </div>
        )}

        {error && (
          <div className="pp-empty3d" style={{ margin: 20, color: '#DC2626' }}>
            {error}
          </div>
        )}

        {!loading &&
          !error &&
          Array.from({ length: numPages }, (_, i) => i + 1).map((pageNum) => (
            <div key={pageNum} className="pp-pdf-page-wrap">
              {watermarkText && (
                <div className="pp-pdf-watermark">{watermarkText}</div>
              )}
              <canvas
                ref={(el) => {
                  if (el) canvasRefs.current.set(pageNum, el);
                  else canvasRefs.current.delete(pageNum);
                }}
                className="pp-pdf-canvas"
              />
            </div>
          ))}
      </div>
    </div>
  );
}

// ===================== v2 data layer (paginated API) — same old screens =====================
// Data: /api/v2/home → courses, /api/v2/n/<id> → subjects / folders, /api/v2/f/<id>?k=v|p&p=N
// (50 per page, infinite scroll), /api/v2/i/<id> → item + prev/next, /api/v2/q?s= → search.
const apiCache = new Map<string, any>();
const PP_HUB = hubFromPath();
try { const rc = new URLSearchParams(window.location.search).get('ref'); if (rc && /^[A-Za-z0-9]{6,16}$/.test(rc) && !localStorage.getItem('pp_ref')) localStorage.setItem('pp_ref', rc); } catch {}
async function api(path: string): Promise<any> {
  if (PP_HUB && (/^\/api\/v2\/(home|q)(\?|$)/.test(path) || /^\/api\/v2\/(n|f|i)\//.test(path))) path += (path.includes('?') ? '&' : '?') + 'hub=' + PP_HUB;
  // busy server (429/503) or a dropped connection: wait a moment and try again quietly (3 tries)
  let r: Response | null = null;
  for (let attempt = 0; ; attempt++) {
    try {
      r = await fetch(getApiBase() + path, { cache: 'no-cache' });
      if ((r.status === 429 || r.status === 503 || r.status >= 520) && attempt < 3) throw new Error('busy');
      break;
    } catch (e) {
      if (attempt >= 3) throw new Error('Network error');
      await new Promise((ok) => setTimeout(ok, [1500, 3000, 5000][attempt] + Math.random() * 1000));
    }
  }
  if (!r.ok) throw new Error(r.status === 404 ? 'Not added yet' : 'Network error');
  const d = await r.json();
  apiCache.set(path, d);
  return d;
}

function useApi(path: string | null, refreshMs = 0) {
  const [data, setData] = useState<any>(() => (path ? apiCache.get(path) || null : null));
  const [err, setErr] = useState('');
  useEffect(() => {
    if (!path) return;
    let off = false;
    setErr('');
    setData(apiCache.get(path) || null);
    const load = () =>
      api(path)
        .then((d) => !off && setData((prev: any) => (prev && JSON.stringify(prev) === JSON.stringify(d) ? prev : d)))
        .catch((e) => !off && !apiCache.get(path) && setErr(String(e.message || e)));
    load();
    const t = refreshMs ? setInterval(load, refreshMs) : null;
    const unlive = onLive('cat', () => load());
    return () => {
      off = true;
      unlive();
      if (t) clearInterval(t);
    };
  }, [path, refreshMs]);
  return { data, err, setData };
}

/** Infinite list: page 0 first, the next 50 when the bottom scrolls into view. */
function usePaged(base: string | null) {
  const [items, setItems] = useState<any[]>(() => (base ? apiCache.get(base + '&p=0')?.items || [] : []));
  const [meta, setMeta] = useState<any>(() => (base ? apiCache.get(base + '&p=0') || null : null));
  const [more, setMore] = useState(false);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState('');
  const pageRef = useRef(0);
  const keyRef = useRef('');
  useEffect(() => {
    const cached = base ? apiCache.get(base + '&p=0') : null;
    setItems(cached?.items || []);
    setMeta(cached || null);
    setMore(!!cached?.more);
    setErr('');
    pageRef.current = 0;
    keyRef.current = base || '';
    if (!base) return;
    setLoading(!cached);
    const k = base;
    api(base + '&p=0')
      .then((d) => {
        if (keyRef.current !== k) return;
        setItems(d.items || []);
        setMeta(d);
        setMore(!!d.more);
      })
      .catch((e) => keyRef.current === k && setErr(String(e.message || e)))
      .finally(() => keyRef.current === k && setLoading(false));
    // live: the catalog changed. Only refresh when the user is still on page 0; a deeper
    // infinite list keeps what it has (rewriting it would move the content under their finger).
    const unlive = onLive('cat', () => {
      if (pageRef.current !== 0 || keyRef.current !== k) return;
      api(k + '&p=0')
        .then((d) => {
          if (keyRef.current !== k) return;
          setItems(d.items || []);
          setMeta(d);
          setMore(!!d.more);
        })
        .catch(() => {});
    });
    return () => unlive();
  }, [base]);
  const loadMore = useCallback(() => {
    if (!base || loading || !more) return;
    const k = base;
    const p = pageRef.current + 1;
    setLoading(true);
    api(base + '&p=' + p)
      .then((d) => {
        if (keyRef.current !== k) return;
        pageRef.current = p;
        setItems((x) => x.concat(d.items || []));
        setMore(!!d.more);
      })
      .catch(() => {})
      .finally(() => keyRef.current === k && setLoading(false));
  }, [base, loading, more]);
  return { items, meta, more, loading, err, loadMore };
}

function Sentinel({ onSee, active }: { onSee: () => void; active: boolean }) {
  const ref = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    if (!active || !ref.current) return;
    const io = new IntersectionObserver((e) => e.some((x) => x.isIntersecting) && onSee(), {
      rootMargin: '600px',
    });
    io.observe(ref.current);
    return () => io.disconnect();
  }, [active, onSee]);
  return <div ref={ref} style={{ height: 1 }} />;
}

const DEFAULT_BANNER = DEFAULT_COURSE_BANNERS['SSC CGL'];
const courseCode = (c: any) => String(c.code || String(c.name || '').slice(0, 3).toUpperCase());
const subjectCode = (s: any) => String(s.code || String(s.name || '').slice(0, 2).toUpperCase());

/** Home banner slider (admin → Banners). Shown only when the admin has added slides. */
function Slider({ slides, onOpenCourse }: { slides: any[]; onOpenCourse: (id: string) => void }) {
  const ref = useRef<HTMLDivElement | null>(null);
  const [i, setI] = useState(0);
  useEffect(() => {
    if (slides.length < 2) return;
    const t = setInterval(() => {
      const el = ref.current;
      if (!el) return;
      const n = (Math.round(el.scrollLeft / el.clientWidth) + 1) % slides.length;
      el.scrollTo({ left: n * el.clientWidth, behavior: 'smooth' });
    }, 4500);
    return () => clearInterval(t);
  }, [slides.length]);
  if (!slides.length) return null;
  return (
    <div className="pp2-slider-wrap">
      <div
        className="pp2-slider"
        ref={ref}
        onScroll={(e) =>
          setI(
            Math.round(
              (e.target as HTMLDivElement).scrollLeft /
                Math.max(1, (e.target as HTMLDivElement).clientWidth)
            )
          )
        }
      >
        {slides.map((s, k) => (
          <button
            key={k}
            type="button"
            className="pp2-slide"
            onClick={() =>
              s.to ? onOpenCourse(String(s.to)) : s.url ? window.open(s.url, '_blank', 'noopener') : null
            }
          >
            <img src={apiUrl(s.img)} alt={s.title || ''} loading={k ? 'lazy' : 'eager'} />
            {s.title && <span>{s.title}</span>}
          </button>
        ))}
      </div>
      {slides.length > 1 && (
        <div className="pp2-dots">
          {slides.map((_, k) => (
            <i key={k} className={k === i ? 'on' : ''} />
          ))}
        </div>
      )}
    </div>
  );
}

/** Registers the name-only login. Waits for the device id; returns a specific, user-readable error per cause. */
async function ppRegisterName(v: string): Promise<{ ok: true } | { ok: false; msg: string }> {
  let u = ppUid();
  for (let i = 0; !u && i < 20; i++) { await new Promise((r) => setTimeout(r, 300)); u = ppUid(); } // device id is minted a moment after first open
  if (!u) return { ok: false, msg: 'Device ID nahi bani — page refresh karke dobara try karein.' };
  let r: Response | null = null;
  try {
    r = await fetch(getApiBase() + '/api/dl/register', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-PP-Shield': 'pp-web-v3' },
      body: JSON.stringify({ u, name: v, ref: (() => { try { return localStorage.getItem('pp_ref') || undefined; } catch { return undefined; } })() }),
    });
  } catch { return { ok: false, msg: 'Internet / server se connect nahi hua — dobara try karein.' }; }
  const d: any = await r.json().catch(() => null);
  if (d?.ok) return { ok: true };
  if (d?.error === 'name_taken') return { ok: false, msg: 'Ye naam kisi aur ne le liya — thoda alag likhein (jaise naam + city).' };
  if (d?.error === 'bad_name') return { ok: false, msg: 'Naam me sirf letters, numbers, space aur . _ - allowed hain (2 se 30 akshar).' };
  if (d?.error === 'bad_uid') return { ok: false, msg: 'Device ID galat hai — page refresh karke dobara try karein.' };
  if (d?.error === 'server' || (r && r.status >= 500)) return { ok: false, msg: 'Server me dikkat hai — thodi der baad try karein.' };
  return { ok: false, msg: `Register nahi ho paya (code ${r ? r.status : '?'}) — dobara try karein.` };
}

// Web direct download is switched off (bot-only). The /api/dl/grant + stream endpoints stay in place; flip to bring the button back.
const PP_WEB_DIRECT = false;
const PP_LOGIN_KEY = 'pp_dl_name';
function ppLoggedName(): string { try { return localStorage.getItem(PP_LOGIN_KEY) || ''; } catch { return ''; } }

/** Name-only permanent login. Closable; streaming requires it (the player is gated), browsing does not. */
function LoginModal({ onDone, onClose }: { onDone: (name: string) => void; onClose: () => void }) {
  const [name, setName] = useState('');
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState('');
  const submit = async () => {
    const v = name.trim().replace(/\s+/g, ' ');
    if (v.length < 2) { setErr('Naam kam se kam 2 akshar ka ho.'); return; }
    setBusy(true); setErr('');
    const rr = await ppRegisterName(v);
    setBusy(false);
    if (!rr.ok) { setErr(rr.msg); return; }
    try { localStorage.setItem(PP_LOGIN_KEY, v); } catch {}
    onDone(v);
  };
  return (
    <div className="pp-login-bg" onClick={onClose}>
      <div className="pp-login-box" onClick={(e) => e.stopPropagation()}>
        <button type="button" className="pp-login-x" aria-label="Close" onClick={onClose}>✕</button>
        <div className="pp-dl-modal-title">👋 Welcome</div>
        <div className="pp-dl-modal-sub">Apna naam likhein — yehi aapka permanent login hai (logout nahi). Login sirf downloads ke liye chahiye, videos bina login ke chalte hain.</div>
        <input
          className="pp-dl-modal-input"
          placeholder="Apna naam"
          value={name}
          maxLength={30}
          autoFocus
          onChange={(e) => setName(e.target.value)}
          onKeyDown={(e) => { if (e.key === 'Enter') void submit(); }}
        />
        {err && <div className="pp-dl-modal-err">{err}</div>}
        <button type="button" className="pp-dl-modal-btn" disabled={busy} onClick={() => void submit()}>{busy ? 'Ek second…' : 'Login karein'}</button>
      </div>
    </div>
  );
}

export function App() {
  // ── In-app history: every screen is a browser-history entry, so the phone's back button /
  // back gesture goes video → topic → subject → course → home inside the site. On home, back
  // leaves the site normally. Video → video and tab switches replace the entry (no pile-up).
  const [route, setRouteState] = useState<ViewRoute>(() => {
    try {
      const s = window.history.state;
      if (s && s.ppRoute && typeof s.ppRoute.view === 'string' && s.ppRoute.view !== 'search')
        return s.ppRoute as ViewRoute;
    } catch {
      // ignore
    }
    return { view: 'home' };
  });
  const routeRef = useRef<ViewRoute>(route);
  routeRef.current = route;

  useEffect(() => {
    try {
      const s = window.history.state || {};
      if (!s.ppRoute) {
        window.history.replaceState({ ...s, ppRoute: routeRef.current, ppIdx: 0 }, '');
      }
    } catch {
      // ignore
    }
    const onPop = (e: PopStateEvent) => {
      const s = e.state;
      if (s && s.ppRoute && typeof s.ppRoute.view === 'string' && s.ppRoute.view !== 'search') {
        setRouteState(s.ppRoute as ViewRoute);
      } else if (!s || !s.ppFs) {
        setRouteState({ view: 'home' });
      }
      try {
        window.scrollTo(0, 0);
      } catch {
        // ignore
      }
    };
    window.addEventListener('popstate', onPop);
    return () => window.removeEventListener('popstate', onPop);
  }, []);

  const [loginName, setLoginName] = useState<string>(() => ppLoggedName());
  const [loginOpen, setLoginOpen] = useState<boolean>(() => !ppLoggedName());
  useEffect(() => {
    // a stored name that the server does not know (new cluster / wiped DB) means logged out again
    const n = ppLoggedName(); const u = ppUid();
    if (!n) return;
    const t = window.setTimeout(() => {
      const uid = ppUid() || u;
      if (!uid) return;
      fetch(getApiBase() + '/api/dl/me?u=' + encodeURIComponent(uid)).then((r) => r.json()).then((d) => {
        if (d && d.ok && d.registered === false) { try { localStorage.removeItem(PP_LOGIN_KEY); } catch {} setLoginName(''); setLoginOpen(true); }
      }).catch(() => {});
    }, 2500);
    return () => window.clearTimeout(t);
  }, []);

  const setRoute = (next: ViewRoute, opts?: { replace?: boolean }) => {
    const cur = routeRef.current;
    if (JSON.stringify(cur) === JSON.stringify(next)) return;
    if (next.view === 'player' && (next as any).vId) ppMintTicket(String((next as any).vId));
    const depth = (r: ViewRoute) =>
      r.view === 'home'
        ? 0
        : r.view === 'course'
        ? 1
        : r.view === 'subject'
        ? 2
        : r.view === 'topic'
        ? 3
        : 4;
    routeRef.current = next;
    setRouteState(next);
    try {
      const idx = Number(window.history.state?.ppIdx) || 0;
      const push =
        !opts?.replace &&
        depth(next) > depth(cur);
      if (push) {
        window.history.pushState({ ppRoute: next, ppIdx: idx + 1 }, '');
      } else {
        window.history.replaceState({ ppRoute: next, ppIdx: idx }, '');
      }
    } catch {
      // ignore
    }
    try {
      window.scrollTo(0, 0);
    } catch {
      // ignore
    }
  };

  const goBackInApp = () => {
    const idx = Number(window.history.state?.ppIdx) || 0;
    if (idx > 0) {
      window.history.back();
      return false;
    }
    return true;
  };

  const goHome = () => {
    const idx = Number(window.history.state?.ppIdx) || 0;
    if (idx > 0) {
      window.history.go(-idx);
    } else {
      setRoute({ view: 'home' }, { replace: true });
    }
  };

  // ── Site settings + courses (admin panel) ──
  const { data: home } = useApi('/api/v2/home', 30000);
  const defaultSiteName = getDefaultSiteName();
  const defaultLogoUrl = getDefaultLogoUrl();
  const defaultLogoText = getDefaultLogoText();
  const site = home?.site || {};
  const siteConfig = {
    appName: String(site.name || defaultSiteName),
    logoText: String(site.logoText || defaultLogoText),
    logoUrl: String(site.logo || (!home ? defaultLogoUrl : '')),
    pdfEnabled: site.pdf !== false,
    announcementText: String(site.notice || ''),
    maintenanceMode: Boolean(site.maint),
    maintenanceMessage: String(
      site.maintMsg ||
        'Website par abhi nayi classes update ho rahi hain. Kripya kuch der baad wapas aayein.'
    ),
    watermarkText: String(site.wm || ''),
    allowSpeedControl: site.speed !== false,
  };
  const gate = site.gate && site.gate.url ? site.gate : null;
  useEffect(() => {
    document.title = siteConfig.appName || defaultSiteName;
  }, [siteConfig.appName, defaultSiteName]);

  // Force Join Gate state
  const [hasJoinedChannel, setHasJoinedChannel] = useState<boolean>(() => {
    try {
      return localStorage.getItem('pp_force_joined_v1') === '1';
    } catch {
      return false;
    }
  });
  const [clickedJoinLinkOnce, setClickedJoinLinkOnce] = useState(false);

  // Global Anti-Download / Anti-Save / Anti-Right-Click Shield
  useEffect(() => {
    const handleContextMenu = (e: MouseEvent) => {
      e.preventDefault();
    };
    const handleKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && ['s', 'u', 'p'].includes(e.key.toLowerCase())) {
        e.preventDefault();
      }
    };
    // no drag-to-save of the player, thumbnails or images (same as the Video Classes site)
    const handleDragStart = (e: DragEvent) => {
      const t = e.target as Element | null;
      if (t && t.closest && t.closest('video, img, .pp-logo, .player')) e.preventDefault();
    };
    window.addEventListener('contextmenu', handleContextMenu);
    window.addEventListener('keydown', handleKeyDown);
    window.addEventListener('dragstart', handleDragStart);
    return () => {
      window.removeEventListener('contextmenu', handleContextMenu);
      window.removeEventListener('keydown', handleKeyDown);
      window.removeEventListener('dragstart', handleDragStart);
    };
  }, []);

  // ── Per-screen data ──
  const nodeId =
    route.view === 'course' ? route.cId : route.view === 'subject' ? route.sId : null;
  const { data: nodeData, err: nodeErr } = useApi(
    nodeId ? '/api/v2/n/' + encodeURIComponent(nodeId) : null,
    30000
  );
  const itemId = route.view === 'player' ? route.vId : route.view === 'pdf' ? route.pId : null;
  const { data: itemData, err: itemErr } = useApi(
    itemId ? '/api/v2/i/' + encodeURIComponent(itemId) : null
  );
  const folderId =
    route.view === 'topic' || route.view === 'player' || route.view === 'pdf'
      ? route.tId || (itemData && itemData.item?.id === itemId ? itemData.f : '') || ''
      : '';
  const pdfTab = route.view === 'topic' && route.tab === 'pdfs' && siteConfig.pdfEnabled;
  const folderBase = folderId
    ? '/api/v2/f/' + encodeURIComponent(folderId) + '?k=' + (pdfTab ? 'p' : 'v')
    : null;
  const folder = usePaged(folderBase);

  // If PDF is turned OFF while user is on PDF view or PDF tab, return to videos view
  useEffect(() => {
    if (!home) return;
    if (!siteConfig.pdfEnabled) {
      if (route.view === 'pdf' || (route.view === 'topic' && route.tab === 'pdfs')) {
        setRoute({ view: 'topic', cId: route.cId, sId: route.sId, tId: route.tId, tab: 'videos' });
      }
    }
  }, [siteConfig.pdfEnabled, route, home]);

  const pathIds = (path: any[] | undefined) => {
    const p = path || [];
    return {
      cId: String(p.find((x: any) => x.kind === 'course')?.id || ''),
      sId: String(p.find((x: any) => x.kind === 'subject')?.id || ''),
      tId: String(p.find((x: any) => x.kind === 'folder')?.id || ''),
    };
  };

  const handleBack = () => {
    if (!goBackInApp()) return;
    if (route.view === 'player' || route.view === 'pdf') {
      const ids = { ...pathIds(itemData?.path), tId: route.tId || pathIds(itemData?.path).tId };
      const cId = route.cId || ids.cId;
      const sId = route.sId || ids.sId;
      if (ids.tId) {
        setRoute({
          view: 'topic',
          cId,
          sId,
          tId: ids.tId,
          tab: route.view === 'pdf' ? 'pdfs' : 'videos',
        });
      } else setRoute({ view: 'home' });
    } else if (route.view === 'topic') {
      const ids = pathIds(folder.meta?.path);
      const sId = route.sId || ids.sId;
      if (sId) setRoute({ view: 'subject', cId: route.cId || ids.cId, sId });
      else setRoute({ view: 'home' });
    } else if (route.view === 'subject') {
      const ids = pathIds(nodeData?.path);
      const cId = route.cId || ids.cId;
      if (cId) setRoute({ view: 'course', cId });
      else setRoute({ view: 'home' });
    } else {
      setRoute({ view: 'home' });
    }
  };

  const loadingBox = <div className="pp-empty3d">Loading…</div>;
  const nodeReady = nodeData && nodeData.node?.id === nodeId;

  return (
    <div
      className="min-h-screen select-none"
      style={site.accent ? ({ '--accent': site.accent } as React.CSSProperties) : undefined}
    >
      {route.view !== 'player' && (PP_HUB || (window as any).__PP_HUB) && <a href={(window as any).__PP_HUB?.base ? `${window.location.protocol}//${(window as any).__PP_HUB.base}/` : '/h'} style={{ position: 'fixed', right: 8, bottom: 8, zIndex: 50, background: '#151b23', color: '#fff', fontSize: 12, padding: '6px 10px', borderRadius: 999, textDecoration: 'none', opacity: 0.85 }}>← Hubs</a>}
      {/* 3D Sticky Header — Clean Student Portal (No Admin/Edit Tools) */}
      <header className="pp-top">
        <div className="pp-bar">
          <button type="button" className="pp-logo" onClick={goHome}>
            {!home ? (
              <>
                <i className="is-text" style={{ background: 'rgba(16,20,28,.08)', color: 'transparent', boxShadow: 'none' }}>·</i>
                <span style={{ display: 'inline-block', width: 96, height: 15, borderRadius: 8, background: 'rgba(16,20,28,.08)' }} />
              </>
            ) : (
              <>
                <i className={siteConfig.logoUrl ? 'has-img' : 'is-text'}>
                  {siteConfig.logoUrl ? (
                    <img src={apiUrl(siteConfig.logoUrl)} alt={siteConfig.appName} />
                  ) : (
                    siteConfig.logoText || defaultLogoText
                  )}
                </i>
                <span>{siteConfig.appName || defaultSiteName}</span>
              </>
            )}
          </button>
          <PointsChip name={loginName} onLogin={() => setLoginOpen(true)} />
        </div>
      </header>

      {loginOpen && !loginName && <LoginModal onDone={(n) => { setLoginName(n); setLoginOpen(false); }} onClose={() => setLoginOpen(false)} />}
      <main className={`pp-wrap ${route.view === 'player' ? 'is-player-view' : ''}`}>
        {siteConfig.announcementText && (
          <div className="pp-notice3d">
            <span>📢</span>
            <span>{siteConfig.announcementText}</span>
          </div>
        )}

        {siteConfig.maintenanceMode ? (
          <div className="pp-empty3d" style={{ marginTop: 32 }}>
            <div style={{ fontSize: 38, marginBottom: 10 }}>🛠️</div>
            <div className="pp-h2" style={{ color: 'var(--fg)', marginBottom: 8 }}>
              Website Maintenance Mode
            </div>
            <div>{siteConfig.maintenanceMessage}</div>
          </div>
        ) : (
          <>
            {route.view !== 'home' && route.view !== 'player' && (
              <div className="pp-navrow">
                <button type="button" className="pp-back" onClick={handleBack}>
                  ← Back
                </button>
              </div>
            )}

            {/* LEVEL 1: COURSES (WITH 3D BANNERS ON HOME PAGE) */}
            {route.view === 'home' && (
              <section style={{ paddingTop: '24px' }}>
                <Slider
                  slides={home?.slides || []}
                  onOpenCourse={(id) => setRoute({ view: 'course', cId: id })}
                />
                {home?.flat && (home.latest || []).length > 0 ? (
                  <>
                    <h1 className="pp-h1">Videos</h1>
                    <div style={{ display: 'grid', gap: 8 }}>
                      {(home.latest || []).filter((it: any) => Array.isArray(it.r) && it.r.length >= 3).map((it: any) => (
                        <button key={it.id} type="button" className="pp-empty3d" style={{ textAlign: 'left', cursor: 'pointer' }}
                          onClick={() => setRoute({ view: 'player', cId: it.r[0], sId: it.r[1], tId: it.r[2], vId: it.id })}>
                          {it.t}{it.d ? ' · ' + it.d : ''}
                        </button>
                      ))}
                    </div>
                  </>
                ) : (<>
                <h1 className="pp-h1">Courses</h1>
                {!home ? (
                  loadingBox
                ) : (home.courses || []).length === 0 ? (
                  <div className="pp-empty3d">Not added yet</div>
                ) : (
                  <div className="pp-grid">
                    {(home.courses || []).map((c: any) => {
                      const bannerImg = apiUrl(c.banner) || DEFAULT_BANNER;
                      return (
                        <div
                          key={c.id}
                          className="pp-course-wrap3d"
                          style={{ '--cc': c.color || 'var(--c1)' } as React.CSSProperties}
                        >
                          <button
                            type="button"
                            className="pp-course-mainbtn"
                            onClick={() => setRoute({ view: 'course', cId: c.id })}
                          >
                            <div className="pp-course-banner">
                              {bannerImg && <img src={bannerImg} alt={c.name} loading="lazy" />}
                              <span className="pp-chip">{courseCode(c)}</span>
                            </div>
                            <div className="pp-course-body">
                              <h2 className="pp-h2">{c.name}</h2>
                              <span
                                style={{
                                  fontFamily: 'var(--f-display)',
                                  fontWeight: 800,
                                  color: 'var(--accent)',
                                  fontSize: 18,
                                }}
                              >
                                →
                              </span>
                            </div>
                          </button>
                        </div>
                      );
                    })}
                  </div>
                )}
                </>)}
              </section>
            )}

            {/* LEVEL 2: SUBJECTS */}
            {route.view === 'course' &&
              (nodeReady ? (
                <section>
                  <h1 className="pp-h1">{nodeData.node.name}</h1>
                  {(nodeData.children || []).length === 0 ? (
                    <div className="pp-empty3d">Not added yet</div>
                  ) : (
                    <div className="pp-grid">
                      {(nodeData.children || []).map((s: any) => (
                        <button
                          key={s.id}
                          type="button"
                          className="pp-card3d"
                          style={
                            { '--cc': s.color || nodeData.node.color || 'var(--c1)' } as React.CSSProperties
                          }
                          onClick={() => setRoute({ view: 'subject', cId: route.cId, sId: s.id })}
                        >
                          <span className="pp-chip">{subjectCode(s)}</span>
                          <h2 className="pp-h2">{s.name}</h2>
                        </button>
                      ))}
                    </div>
                  )}
                </section>
              ) : nodeErr ? (
                <div className="pp-empty3d">Not added yet</div>
              ) : (
                loadingBox
              ))}

            {/* LEVEL 3: TOPICS */}
            {route.view === 'subject' &&
              (nodeReady ? (
                <section>
                  <h1 className="pp-h1">{nodeData.node.name}</h1>
                  {(nodeData.children || []).length === 0 ? (
                    <div className="pp-empty3d">Not added yet</div>
                  ) : (
                    <div className="pp-list3d">
                      {(nodeData.children || []).map((tp: any, idx: number) => (
                        <button
                          key={tp.id}
                          type="button"
                          className="pp-card3d"
                          style={
                            { '--cc': nodeData.node.color || 'var(--c1)' } as React.CSSProperties
                          }
                          onClick={() =>
                            setRoute({
                              view: 'topic',
                              cId: route.cId,
                              sId: route.sId,
                              tId: tp.id,
                              tab: 'videos',
                            })
                          }
                        >
                          <span className="pp-chip">{idx + 1}</span>
                          <h3 className="pp-h3">{tp.name}</h3>
                        </button>
                      ))}
                    </div>
                  )}
                </section>
              ) : nodeErr ? (
                <div className="pp-empty3d">Not added yet</div>
              ) : (
                loadingBox
              ))}

            {/* LEVEL 4: TOPIC CONTENT (VIDEOS + OPTIONAL PDF BUTTON) */}
            {route.view === 'topic' &&
              (() => {
                const showPdfButton = siteConfig.pdfEnabled;
                const activeTab = showPdfButton && route.tab === 'pdfs' ? 'pdfs' : 'videos';
                const name = folder.meta?.node?.name || '';
                return (
                  <section>
                    <div
                      style={{
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        flexWrap: 'wrap',
                        gap: 12,
                        marginBottom: 18,
                      }}
                    >
                      <h1 className="pp-h1" style={{ marginBottom: 0 }}>
                        {name || '…'}
                      </h1>

                      {showPdfButton && (
                        <div style={{ display: 'flex', gap: 10 }}>
                          <button
                            type="button"
                            className={`pp-btn3d ${activeTab === 'videos' ? 'pri' : ''}`}
                            onClick={() => setRoute({ ...route, tab: 'videos' }, { replace: true })}
                          >
                            ▶ Videos
                          </button>
                          <button
                            type="button"
                            className={`pp-btn3d ${activeTab === 'pdfs' ? 'pri' : ''}`}
                            onClick={() => setRoute({ ...route, tab: 'pdfs' }, { replace: true })}
                          >
                            📄 PDF
                          </button>
                        </div>
                      )}
                    </div>

                    {folder.items.length === 0 ? (
                      folder.loading || !folder.meta ? (
                        folder.err ? <div className="pp-empty3d">Not added yet</div> : loadingBox
                      ) : (
                        <div className="pp-empty3d">Not added yet</div>
                      )
                    ) : (
                      <div className="pp-list3d">
                        {activeTab === 'videos' && <PrefetchTopVideos videos={folder.items} />}
                        {folder.items.map((v: any) => (
                          <button
                            key={v.id}
                            type="button"
                            className="pp-vrow3d"
                            onMouseEnter={() => v.k === 'v' && prefetchVideoHead(v.id, undefined, true)}
                            onTouchStart={() => v.k === 'v' && prefetchVideoHead(v.id, undefined, true)}
                            onFocus={() => v.k === 'v' && prefetchVideoHead(v.id, undefined, true)}
                            onClick={() =>
                              v.k === 'p'
                                ? setRoute({
                                    view: 'pdf',
                                    cId: route.cId,
                                    sId: route.sId,
                                    tId: route.tId,
                                    pId: v.id,
                                  })
                                : setRoute({
                                    view: 'player',
                                    cId: route.cId,
                                    sId: route.sId,
                                    tId: route.tId,
                                    vId: v.id,
                                  })
                            }
                          >
                            <span className="pp-playicon">{v.k === 'p' ? '📄' : '▶'}</span>
                            <span className="t">{v.t}</span>
                          </button>
                        ))}
                      </div>
                    )}
                    <Sentinel onSee={folder.loadMore} active={folder.more && !folder.loading} />
                  </section>
                );
              })()}

            {/* LEVEL 5A: PROTECTED VIDEO PLAYER VIEW */}
            {route.view === 'player' &&
              (() => {
                if (!itemData || itemData.item?.id !== route.vId)
                  return itemErr ? <div className="pp-empty3d">Not added yet</div> : loadingBox;
                const v = itemData.item;
                const tId = folderId;
                const prevVideo = itemData.prev || null;
                const nextVideo = itemData.next || null;
                const list = folder.items.filter((x: any) => x.k !== 'p');
                const hasMultipleLectures =
                  Boolean(prevVideo || nextVideo) || (folder.meta?.nv || list.length) > 1;
                const goVideo = (id: string) =>
                  setRoute({ view: 'player', cId: route.cId, sId: route.sId, tId, vId: id });

                return (
                  <section>
                    <div
                      style={{
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        flexWrap: 'wrap',
                        gap: 12,
                        marginBottom: 18,
                      }}
                    >
                      <div className="pp-title-row">
                        <h1 className="pp-h1" style={{ marginBottom: 0 }}>
                          {v.t}
                        </h1>
                        <button
                          type="button"
                          className="pp-dl-icon-btn"
                          title="Download"
                          aria-label="Download"
                          onClick={() => window.dispatchEvent(new CustomEvent('pp-dl-open', { detail: { id: v.id } }))}
                        >
                          ⬇
                        </button>
                      </div>

                      {siteConfig.pdfEnabled && (folder.meta?.np || 0) > 0 && (
                        <button
                          type="button"
                          className="pp-btn3d"
                          onClick={() =>
                            setRoute({
                              view: 'topic',
                              cId: route.cId,
                              sId: route.sId,
                              tId,
                              tab: 'pdfs',
                            })
                          }
                        >
                          📄 PDF
                        </button>
                      )}
                    </div>

                    <ProtectedVideoPlayer
                      key={v.id}
                      videoId={v.id}
                      watermarkText={siteConfig.watermarkText}
                      allowSpeedControl={siteConfig.allowSpeedControl}
                      title={v.t}
                      posterUrl={apiUrl(v.th) || undefined}
                      brandName={siteConfig.appName}
                      nextVideo={nextVideo ? { id: nextVideo.id } : null}
                    />
                    {v.ds && <p className="pp2-desc">{v.ds}</p>}

                    {hasMultipleLectures && (
                      <div className="pp-nav-controls">
                        {prevVideo ? (
                          <button type="button" className="pp-btn3d" onClick={() => goVideo(prevVideo.id)}>
                            ← Previous
                          </button>
                        ) : (
                          <div />
                        )}

                        {nextVideo ? (
                          <button
                            type="button"
                            className="pp-btn3d pri"
                            onClick={() => goVideo(nextVideo.id)}
                          >
                            Next →
                          </button>
                        ) : (
                          <div />
                        )}
                      </div>
                    )}

                    {list.length > 1 && (
                      <div className="pp-list3d" style={{ marginTop: '20px' }}>
                        {list.map((x: any) => (
                          <button
                            key={x.id}
                            type="button"
                            className={`pp-vrow3d ${x.id === v.id ? 'on' : ''}`}
                            onMouseEnter={() => prefetchVideoHead(x.id, undefined, true)}
                            onTouchStart={() => prefetchVideoHead(x.id, undefined, true)}
                            onClick={() => goVideo(x.id)}
                          >
                            <span className="pp-playicon">▶</span>
                            <span className="t">{x.t}</span>
                          </button>
                        ))}
                        <Sentinel onSee={folder.loadMore} active={folder.more && !folder.loading} />
                      </div>
                    )}
                  </section>
                );
              })()}

            {/* LEVEL 5B: PROTECTED NON-DOWNLOADABLE WEB PDF VIEWER */}
            {route.view === 'pdf' &&
              (() => {
                if (!siteConfig.pdfEnabled) return null;
                if (!itemData || itemData.item?.id !== route.pId)
                  return itemErr ? <div className="pp-empty3d">Not added yet</div> : loadingBox;
                return (
                  <section>
                    <h1 className="pp-h1">{itemData.item.t}</h1>
                    <ProtectedPdfCanvasViewer
                      pdfId={itemData.item.id}
                      watermarkText={siteConfig.watermarkText}
                    />
                  </section>
                );
              })()}

          </>
        )}
      </main>

      {/* FORCE JOIN CHANNEL GATE MODAL (admin → Settings) */}
      {gate && !hasJoinedChannel && (
        <div className="pp-modal-overlay">
          <div className="pp-modal3d" style={{ textAlign: 'center' }}>
            <div
              style={{
                width: 64,
                height: 64,
                margin: '0 auto 14px',
                borderRadius: 18,
                background: 'linear-gradient(145deg, #2563EB, #1D4ED8)',
                color: '#fff',
                display: 'grid',
                placeItems: 'center',
                fontSize: 30,
                boxShadow: '0 6px 0 #1E3A8A',
              }}
            >
              🚀
            </div>
            <h2 className="pp-h2" style={{ marginBottom: 8 }}>
              {gate.text || 'Join Official Channel First'}
            </h2>
            <p style={{ color: 'var(--muted)', marginBottom: 20, fontSize: 15 }}>
              {gate.msg ||
                'Sabhi Free Video Classes dekhne ke liye pehle hamara Official Channel join karein!'}
            </p>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
              <a
                href={gate.url || '#'}
                target="_blank"
                rel="noopener noreferrer"
                className="pp-btn3d pri"
                style={{ textDecoration: 'none', width: '100%' }}
                onClick={() => setClickedJoinLinkOnce(true)}
              >
                🚀 {gate.text || 'Join Official Channel'}
              </a>
              <button
                type="button"
                className="pp-btn3d"
                style={{ width: '100%' }}
                onClick={() => {
                  if (!clickedJoinLinkOnce) {
                    setClickedJoinLinkOnce(true);
                    return;
                  }
                  try {
                    localStorage.setItem('pp_force_joined_v1', '1');
                  } catch {
                    // ignore
                  }
                  setHasJoinedChannel(true);
                }}
              >
                {clickedJoinLinkOnce
                  ? '✅ Maine Join Kar Liya (Unlock Website)'
                  : '🔒 Pehle Upar Join Button Dabayein'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export default App;
