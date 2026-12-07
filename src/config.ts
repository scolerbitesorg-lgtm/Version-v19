// Runtime + Vite build-time frontend configuration (production-v3)
// Precedence: window.__APP_CONFIG__ / window.__ROJGAR_CONFIG__ > VITE_* env > safe defaults.
// Never hardcodes any live/preview host or embeds any credentials.

export interface AppRuntimeConfig {
  apiBaseUrl?: string;
  siteName?: string;
  siteTagline?: string;
  logoUrl?: string;
  logoText?: string;
}

declare global {
  interface Window {
    __APP_CONFIG__?: AppRuntimeConfig;
    __ROJGAR_CONFIG__?: AppRuntimeConfig;
  }
}

export const DEFAULT_SITE_NAME = 'Rojgar Bull';
export const DEFAULT_SITE_TAGLINE =
  'Interactive competitive exam learning portal with high-speed video classes and study notes.';
export const DEFAULT_LOGO_TEXT = 'RB';

function cleanUrl(v?: string): string {
  return String(v || '').trim().replace(/\/+$/, '');
}

function readRuntime(): AppRuntimeConfig {
  if (typeof window === 'undefined') return {};
  return window.__APP_CONFIG__ || window.__ROJGAR_CONFIG__ || {};
}

const metaEnv = ((import.meta as any).env || {}) as Record<string, string | undefined>;

/** Backend origin ('' = same-origin). Supports VITE_API_BASE_URL (preferred) and legacy VITE_API_BASE. */
export function getApiBase(): string {
  const rt = readRuntime();
  const raw = rt.apiBaseUrl ?? metaEnv.VITE_API_BASE_URL ?? metaEnv.VITE_API_BASE ?? '';
  return cleanUrl(raw);
}

/** Resolve /api/* paths against configured API base; leaves absolute URLs untouched. */
export function apiUrl(u?: string): string | undefined {
  if (!u) return u;
  return u.startsWith('/api/') ? getApiBase() + u : u;
}

export function getDefaultSiteName(): string {
  const rt = readRuntime();
  return String(rt.siteName || metaEnv.VITE_SITE_NAME || DEFAULT_SITE_NAME).trim() || DEFAULT_SITE_NAME;
}

export function getDefaultSiteTagline(): string {
  const rt = readRuntime();
  return (
    String(rt.siteTagline || metaEnv.VITE_SITE_TAGLINE || DEFAULT_SITE_TAGLINE).trim() ||
    DEFAULT_SITE_TAGLINE
  );
}

export function getDefaultLogoUrl(): string {
  const rt = readRuntime();
  return String(rt.logoUrl || metaEnv.VITE_SITE_LOGO_URL || '').trim();
}

export function getDefaultLogoText(): string {
  const rt = readRuntime();
  return String(rt.logoText || metaEnv.VITE_SITE_LOGO_TEXT || DEFAULT_LOGO_TEXT).trim() || DEFAULT_LOGO_TEXT;
}
