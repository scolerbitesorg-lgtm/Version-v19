import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import path from 'path';
import { defineConfig, loadEnv } from 'vite';

function escapeHtml(s: string): string {
  return s
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '');
  const siteName = (env.VITE_SITE_NAME || 'Rojgar Bull').trim() || 'Rojgar Bull';
  const siteTagline =
    (env.VITE_SITE_TAGLINE ||
      'Interactive competitive exam learning portal with high-speed video classes and study notes.').trim();
  const apiBase = (env.VITE_API_BASE_URL || env.VITE_API_BASE || '').trim().replace(/\/+$/, '');
  const logoUrl = (env.VITE_SITE_LOGO_URL || '').trim();

  let apiPreconnect = '';
  if (/^https?:\/\//i.test(apiBase)) {
    try {
      const origin = new URL(apiBase).origin;
      apiPreconnect = `\n    <link rel="preconnect" href="${escapeHtml(origin)}" crossorigin />`;
    } catch {
      apiPreconnect = '';
    }
  }

  let prehydrateLogo = '';
  if (logoUrl) {
    const resolved = logoUrl.startsWith('/api/') ? apiBase + logoUrl : logoUrl;
    prehydrateLogo = `<i><img alt="${escapeHtml(siteName)}" src="${escapeHtml(resolved)}"></i>`;
  }

  return {
    plugins: [
      react(),
      tailwindcss(),
      {
        name: 'rojgar-html-brand',
        transformIndexHtml(html) {
          return html
            .replace(/__SITE_NAME__/g, escapeHtml(siteName))
            .replace(/__SITE_TAGLINE__/g, escapeHtml(siteTagline))
            .replace(/__API_PRECONNECT__/g, apiPreconnect)
            .replace(/__PREHYDRATE_LOGO__/g, prehydrateLogo);
        },
      },
    ],
    resolve: {
      alias: {
        '@': path.resolve(__dirname, '.'),
      },
    },
    server: {
      hmr: process.env.DISABLE_HMR !== 'true',
      watch: process.env.DISABLE_HMR === 'true' ? null : {},
    },
  };
});
