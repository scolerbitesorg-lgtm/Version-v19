# Rojgar Bull — Production v3 A-to-Z Hinglish Guide (`README.md`)

> Production-v3 mein learner catalog, admin tools aur permissioned video staging alag rakhe gaye hain. Preview aur live ko mix na karein. Pehle test, phir sirf owner ki approval ke baad live deploy.

---

## Table of Contents

1. [Project Overview & Architecture Diagram](#1-project-overview--architecture-diagram)
2. [Folder & File-by-File Breakdown](#2-folder--file-by-file-breakdown)
3. [End-to-End Flow: User Web, Admin Panel, Main Bot & Reader Bots](#3-end-to-end-flow-user-web-admin-panel-main-bot--reader-bots)
4. [Permissioned Video Detection & Telegram Bot API Rules (`video-ingest.ts`)](#4-permissioned-video-detection--telegram-bot-api-rules-video-ingestts)
5. [Multi-Bot Reader / Helper System, Watchdog & Manual Re-Live (`pp3.ts`)](#5-multi-bot-reader--helper-system-watchdog--manual-re-live-pp3ts)
6. [Speed, Caching & Production Hardening (`response-cache.ts` & SQLite WAL)](#6-speed-caching--production-hardening-response-cachets--sqlite-wal)
7. [Complete `.env.example` & Har Environment Variable Ka Explanation](#7-complete-envexample--har-environment-variable-ka-explanation)
8. [Local Setup, Build & Test (Node 22+, Express, Vite, SQLite, ffmpeg)](#8-local-setup-build--test-node-22-express-vite-sqlite-ffmpeg)
9. [Same Code Se 2nd Identical Website Kaise Banayein (Isolated Clone Guide)](#9-same-code-se-2nd-identical-website-kaise-banayein-isolated-clone-guide)
10. [Free & Low-Cost Hosting Guide (Official Verified Rules & Caveats)](#10-free--low-cost-hosting-guide-official-verified-rules--caveats)
11. [Backup, Restore & Preview-to-Live Promotion Playbook](#11-backup-restore--preview-to-live-promotion-playbook)
12. [Admin Panel, API Contract & Bot Command Cheat-Sheet](#12-admin-panel-api-contract--bot-command-cheat-sheet)
13. [Common Troubleshooting (409 Conflict, Node 22, ffmpeg, Watchdog, CORS)](#13-common-troubleshooting-409-conflict-node-22-ffmpeg-watchdog-cors)
14. [Official Verified Sources](#14-official-verified-sources)

---

## 1. Project Overview & Architecture Diagram

**Rojgar Bull** ek fast, mobile-first online learning & video-class platform hai jismein:
- **User Web (Students ke liye):** React 19 + Vite + Tailwind CSS SPA — courses, subjects, topics, study notes/PDFs aur fast seeking video player (`Rojgar Bull` branding).
- **Admin Panel (Owner/Operator ke liye):** Lightweight standalone static UI (`admin-web/static/index.html`) — folder/video management, broken video report, analytics, lazy-loaded **Reader Bots & Staging** tab, activity log aur one-click backup download.
- **Always-On Backend Server:** Single Node 22+ Express + TypeScript server jo local **SQLite (`node:sqlite`, WAL mode)** database, **ffmpeg** (MPEG-TS -> MP4 remux), response cache + gzip, secure HMAC-signed video/PDF streaming aur **Telegram Bot API** integration chalata hai.
- **Main Bot + Permissioned Reader/Helper Bots:** Main Bot owner controls + approval workflow deta hai; Reader/Helper Bots allowlisted chats se official Telegram Bot API updates capture karke **Staged Batches** banate hain — **operator approval ke bina kuch bhi public website par nahi jata**.

```text
+------------------------------------------------------------------------------+
|                            ROJGAR BULL (PRODUCTION-V3)                       |
+------------------------------------------------------------------------------+
|                                                                              |
|   [ Students / Browser ]                 [ Owner / Operator Browser ]        |
|   User Web (React 19 + Vite)             Admin Panel (admin-web/static)      |
|   - Same-origin OR Vercel static         - Same-origin OR separate host      |
|   - Configurable API Base URL            - Configurable API Base URL         |
|              |                                         |                     |
|              | HTTPS (JSON + HMAC Media Stream)        | HTTPS (Bearer/Auth) |
|              v                                         v                     |
|   +----------------------------------------------------------------------+   |
|   |            Express + TypeScript Backend (Node 22+, Port 8080)        |   |
|   |                                                                      |   |
|   |  - server.ts          : Core HTTP server, streaming, ffmpeg remux,   |   |
|   |                         CORS/security, Main Telegram Bot loop        |   |
|   |  - pp2.ts             : v2 catalog tree, SQLite WAL, queue, search   |   |
|   |  - ppan.ts            : Admin login (scrypt/HMAC), analytics, CSV    |   |
|   |  - fmp4.ts / ppspeed.ts: Media chunk/fMP4 helpers & disk/RAM limits  |   |
|   |  - video-ingest.ts *  : Permissioned video normalization & dedupe    |   |
|   |  - pp3.ts *           : Reader Bots, Staged Batches, Watchdog        |   |
|   |  - response-cache.ts *: ETag + short-TTL cache + write invalidation  |   |
|   +-------------------+-------------------------------+------------------+   |
|                       |                               |                      |
|                       v                               v                      |
|        +-----------------------------+   +-------------------------------+   |
|        |   Persistent DATA_DIR Disk  |   |  Official Telegram Bot API    |   |
|        |  - pp2.sqlite (+ -wal/-shm) |   |  - Main Bot (TELEGRAM_BOT_    |   |
|        |  - ppan.sqlite (+ -wal/-shm)|   |    TOKEN): owner panel,       |   |
|        |  - uploads / thumb cache    |   |    approve/publish/relive     |   |
|        |  - ffmpeg OS binary (remux) |   |  - Reader Bots (named env     |   |
|        +-----------------------------+   |    TELEGRAM_READER_*_TOKEN):  |   |
|                                          |    allowlisted chat capture   |   |
|                                          |    -> Staged Batches ONLY     |   |
|                                          +-------------------------------+   |
|                                                                              |
|   (* = production-v3 modules; verify via `npm test` & preview first) |
+------------------------------------------------------------------------------+
```

---

## 2. Folder & File-by-File Breakdown

| Path | Role / Kaam (Hinglish) | Status |
| :--- | :--- | :--- |
| `server.ts` | Main Express server: health check (`/api/health`), media streaming (`/api/media/stream/:opaqueId`), ffmpeg MPEG-TS remux, CORS/origin checks, Main Telegram Bot polling/webhook | Existing core |
| `pp2.ts` | v2 SQLite schema (`nodes`, `items`, `sources`, `known_chats`, `queue`, `audit`, `dups`), public `/api/v2/*` catalog APIs aur `/api/admin/v2/*` CRUD | Existing core |
| `ppan.ts` | Admin authentication (`scrypt` password hash + HMAC session token, magic login), user heartbeat analytics (`/api/v2/u/*`), CSV export | Existing core |
| `fmp4.ts` | Fragmented MP4 helper (optional `PP_FSTREAM=1` mode; default `PP_FSTREAM=0` classic stream reliable seeking ke liye recommended) | Existing core |
| `ppspeed.ts` | RAM/disk chunk cache limits aur concurrency guard (`PP_DISK_CACHE_GB`, `PP_MAX_STREAMS`, `PP_RSS_SHED_MB`) | Existing core |
| `pp3.ts` | **Reader Bots & Staging engine:** SQLite tables (`reader_bots`, `staged_batches`, `staged_items`, `reader_bot_events`), allowlist enforcement, 1-click publish/unlive/discard/relive, health watchdog | v3 |
| `video-ingest.ts` | **Permissioned Video Normalization:** standard `video`, `document` (`video/*` ya `.mp4/.mkv/.ts/.m4v/.webm/.mov/.avi/.flv`), forwarded videos, albums, captionless fallback title, edited captions, duplicate check, 0-duration/broken flag | v3 |
| `response-cache.ts` | **Fast Response Cache:** ETag + short-TTL in-memory cache (`/api/v2/home`, trees, analytics) jo kisi bhi write/publish/unlive par turant invalidate hoti hai + gzip | v3 |
| `src/` (`App.tsx`, `components/`, `index.css`) | **User Web Frontend** (React 19 + Vite + Tailwind) — `Rojgar Bull` branding, responsive mobile UI, `ProtectedVideoPlayer.tsx`, `CourseArtwork.tsx` | Existing core |
| `admin-web/static/index.html` | **Production-v3 Admin Panel** — lightweight standalone HTML/JS UI, configurable API base (generated config ya same-origin default), lazy tabs (Reader Bots & Staging, Analytics, Broken Videos, Backup/Logs), pagination, skeletons, 390px mobile responsive | v3 |
| `tests/*.test.mjs` | Automated Node test suite (`npm test`) — ingest normalization, staging -> publish -> watchdog auto-unlive -> manual relive, cache/ETag invalidation, API checks | v3 |
| `package.json` | Dependencies & scripts (`npm run build:all`, `npm start`, `npm test`, `npm run build`, `npm run lint`) | Existing + v3 scripts |
| `.env.example` | Safe template jismein sirf placeholder values hain (kabhi real secrets commit nahi hote) | Cloneable template |
| `vercel.json` | Optional Vercel static frontend routing config (sirf static UI ke liye; heavy backend/video VPS par chalta hai) | Existing config |

---

**User frontend build:** `npm run build` produces the learner UI from editable React/Vite source in `src/`. The existing learner UI and Rojgar Bull logo fixes are preserved. `VITE_API_BASE_URL` sets the frontend API origin for split hosting; leave it blank for same-origin. Public branding in the site database is authoritative once loaded. Preview is isolated and never points to the production API.

## 3. End-to-End Flow: User Web, Admin Panel, Main Bot & Reader Bots

1. **Content Capture (Permissioned Only):**
   - **Direct Storage / Main Bot:** Owner storage channel (`TELEGRAM_PRIVATE_CHANNEL_ID`) ya allowlisted source chat mein jab koi authorized video aata hai (ya owner forward/import karta hai), `video-ingest.ts` uska metadata normalize karta hai (title, duration, size, MIME/extension, duplicate check, MPEG-TS detection).
   - **Reader/Helper Bots:** Agar aapne ek ya zyada Reader Bots configure kiye hain (`TELEGRAM_READER_*_TOKEN`), to wo sirf apne allowlisted chats se official Bot API updates capture karke **Staged Batch** (`pp3.ts`) mein save karte hain. Yeh videos **public website par dikhai nahi dete** jab tak owner approve na kare.

2. **Owner Review & 1-Click Publish:**
   - Main Bot owner ko Telegram par batch summary bhejta hai (ya owner Admin Panel ke **Reader Bots & Staging** tab mein dekhta hai).
   - Owner batch items inspect karke 1 click mein **Publish** (live on website), **Unlive** (hide without deleting), ya **Discard** kar sakta hai.
   - Publish hote hi `response-cache.ts` public `/api/v2/home` cache invalidate kar deta hai taaki students ko nayi videos turant dikhein.

3. **Student Playback (User Web):**
   - Student User Web kholta hai -> `GET /api/v2/home` fast cached JSON + ETag se turant load hota hai.
   - Video play karne par backend `STREAM_HMAC_SECRET` se short-lived signed stream session mint karta hai (`POST /api/media/session`) aur `/api/media/stream/:opaqueId` se range-seeking stream serve karta hai (`PP_FSTREAM=0` default Chrome/mobile seek hangs bachata hai; MPEG-TS videos `ffmpeg` se remux hokar smoothly chalte hain).

4. **Health Watchdog & Manual Re-Live:**
   - Agar koi Reader Bot genuinely fail ho jaye (revoked token, kicked from chat, repeated API/polling failure, ya operator pause), watchdog us bot ke saare live batches ko automatically `unlive` kar deta hai aur owner ko alert karta hai. Recovery ke baad owner **Manual Re-Live** dabakar wapas live karta hai.

---

## 4. Permissioned Video Detection & Telegram Bot API Rules (`video-ingest.ts`)

### Kya-Kya Video Formats Detect Hote Hain?
`video-ingest.ts` har incoming official Telegram update (`message`, `channel_post`, `edited_message`, `edited_channel_post`) ko normalize karta hai:
- Standard Telegram `video` messages.
- `document` attachments jinka MIME type `video/*` ho **ya** filename extension `.mp4`, `.mkv`, `.ts`, `.m4v`, `.webm`, `.mov`, `.avi`, `.flv` ho.
- **Forwarded videos** (owner/admin dwara forward kiye gaye messages — `forward_origin` / caption preserve hota hai).
- **Media groups / Albums** (`media_group_id` se grouped items properly track hote hain).
- **Captionless videos:** Agar caption khali ho, to smart fallback title original filename (extension clean karke) ya structured message ID se banta hai.
- **Edited captions:** `edited_message` aur `edited_channel_post` par title/metadata in-place update hota hai bina duplicate entry banaye.
- **Duplicate detection & Quality flags:** Same `(chat_id, msg_id)` ya same `file_unique_id` par duplicate avoid hota hai; `0` duration / missing file metadata wale items broken-check ke liye flag hote hain; `.ts` / MPEG-TS videos `ffmpeg` remux pipeline mein mark hote hain.

### Important: Telegram Bot API Ke Official Rules (Bots vs Other Bots & Purani History)

Telegram ke official **Bots FAQ** (`https://core.telegram.org/bots/faq`) ke mutabiq do strict platform rules hain jinko samajhna bahut zaroori hai:

1. **"Why doesn't my bot see messages from other bots?"**
   - Telegram official policy: **Koi bhi Telegram Bot kisi dusre Bot ke bheje hue messages groups mein nahi dekh sakta — chahe Privacy Mode OFF ho ya bot Group Admin ho.** Telegram ne yeh rule bot-to-bot infinite loops rokne ke liye platform level par lagaya hai.
2. **Group Join Se Pehle Ki Purani History:**
   - Standard Telegram Bot API (`getUpdates` / Webhook) bot ko sirf **join hone ke baad** aane wale naye updates deta hai; bot arbitrary old group chat history retroactively scrape nahi kar sakta.

### Rojgar Bull `production-v3` Ka Policy-Safe Tarika (No Bypass, No Probing, No Scraping)

`production-v3` **kabhi bhi** Telegram restrictions bypass nahi karta:
- **NO** mass message-ID probing (`1..latest_id` blind scan).
- **NO** user-session (`TELEGRAM_USER_SESSION`) / personal account scraping bypass.
- **NO** unpermitted cross-chat scraping.

Iske bajay **3 official, reliable aur ban-safe workflows** supported hain:
1. **Real-Time Official Bot API Updates (Allowlisted Chats):**
   - **Channels:** Bot ko channel ka Admin banayein (post read permission ke saath) -> `channel_post` aur `edited_channel_post` turant milte hain.
   - **Groups:** `@BotFather` -> `/mybots` -> Bot Settings -> Group Privacy -> **Turn off** (ya bot ko Group Admin banayein) -> human admins/teachers dwara bheji gayi sabhi videos turant detect hoti hain.
2. **Owner-Forward Handoff:** Jis media ko aap own karte ho ya jiske reuse ki permission hai, Telegram app se Main Bot ke private chat mein forward/upload karo. Woh pehle stage hoga; list check karke publish karo. `/stage` se supported video par reply bhi kar sakte ho. `/scan` aur `/backfill` isi workflow ka guide dikhate hain. Protected sharing ko bypass nahi karta, aur metadata-only JSON upload abhi supported nahi hai.
3. **Existing Bot (Relay):** Agar helper already kisi aur app se chalta hai, ek aur poller mat chalao. Owner-authenticated API se reader `mode: "relay"` register karo. Existing service wahi updates forward kare jo use Telegram ne already diye hain, aur periodic heartbeat bheje. `scripts/reader-relay.mjs` signed requests bana deta hai. Saare chat IDs allowlist se check hote hain; private video ko pehle owner approve karta hai. See the relay example below.

---

## 5. Multi-Bot Reader / Helper System, Watchdog & Manual Re-Live (`pp3.ts`)

### 1. Security First: Credentials Sirf Named Environment Variables Se
- Reader/Helper bots ke tokens **kabhi bhi** Admin Panel UI, HTTP API request body, ya SQLite database mein plaintext store nahi kiye jaate.
- Server ke `.env` file mein named env variables set kiye jaate hain, jaise:
  ```env
  TELEGRAM_READER_MATHS_TOKEN="REPLACE_WITH_READER_BOT_1_TOKEN"
  TELEGRAM_READER_GS_TOKEN="REPLACE_WITH_READER_BOT_2_TOKEN"
  ```
- Admin Panel / API (`POST /api/admin/v3/readers`) mein aap sirf **`tokenEnv`** ka naam dete hain (e.g., `"TELEGRAM_READER_MATHS_TOKEN"`), actual token nahi! Backend runtime par `process.env[tokenEnv]` validate karta hai (naming guard: `^TELEGRAM_READER_[A-Z0-9_]+_TOKEN$`).

### 2. Allowlist + Staging Gate (Nothing Goes Public Automatically)
- Har Reader Bot ke paas apna explicit **`chatIds` allowlist** hota hai. Allowlist ke bahar kisi bhi chat ka update ignore kiya jata hai.
- Reader Bot sirf **capture-only** mode mein chalta hai: detect hui videos `staged_batches` + `staged_items` tables mein `status = 'staged'` ke saath save hoti hain.
- Jab tak operator explicitly **Publish** (`POST /api/admin/v3/batches/:id` with `{ "action": "publish" }`, ya Main Bot ke inline button se) na dabaye, public `/api/v2/home` par ek bhi staged video nahi dikhta.

### 3. Critical Design Rule: "No Messages" Does NOT Mean "Bot is Down"!

Bahut log yahan galti karte hain: agar kisi study group mein 3 din se koi nayi video upload hi nahi hui, to kya Reader Bot kharab ho gaya? **BILKUL NAHI!**
- **Quiet Chat = Healthy Idle:** Agar group shant hai aur koi naya message nahi aa raha, to `getUpdates` cleanly empty array `[]` return karega aur `getMe` `200 OK` dega. Iska matlab bot **zinda aur healthy** hai — uske live batches ko unlive karna galat hoga.
- **Asli Failure Signals Jo Watchdog Check Karta Hai:**
  - `getMe` health check fail hona (`401 Unauthorized` = token revoked/deleted).
  - Polling / Bot API consecutive errors (`403 Forbidden` = bot blocked ya allowlisted chat se kick ho gaya, `409 Conflict` = kahin aur duplicate polling chal rahi hai, ya network/API failure jo `staleSeconds` threshold cross kar de).
  - Heartbeat loop stall hona (`heartbeatSeconds` interval par fresh check update na aana aur `staleSeconds` paar ho jana).
  - Operator dwara manual **Pause** (`POST /api/admin/v3/readers/:id` with `{ "action": "pause" }`).

### 4. Auto-Unlive Watchdog & Manual Re-Live Flow
1. **Failure Detected:** Jaise hi koi active Reader Bot real health-failure threshold cross karta hai (ya pause hota hai), watchdog:
   - Us Reader Bot ke saare `live` batches ka status automatically **`unlive`** kar deta hai.
   - Public `/api/v2/home` cache turant invalidate hoti hai -> wo batches students ko dikhna band ho jaate hain.
   - **Data Safe:** SQLite se ek bhi row delete nahi hoti!
   - `reader_bot_events` mein exact reason + timestamp log hota hai aur Main Bot owner ko alert bhejta hai.
2. **Recovery + Manual Re-Live (No Blind Auto-Republish):**
   - Owner problem fix karta hai (token rotate karke server restart, ya bot ko group mein wapas add karke Admin Panel mein **Check** / **Resume** dabata hai).
   - Bot wapas `healthy` dikhne ke baad bhi system blind auto-publish nahi karta — owner consciously **Re-Live (`relive`)** click karta hai (Admin Panel ya Main Bot alert button se) taaki galti se adhura ya galat batch live na ho.

---

## 6. Speed, Caching & Production Hardening (`response-cache.ts` & SQLite WAL)

- **SQLite WAL Mode & Pragmas:** `pp2.ts` already use karta hai:
  - `PRAGMA journal_mode=WAL` (readers writers ko block nahi karte)
  - `PRAGMA synchronous=NORMAL` (fast safe writes)
  - `PRAGMA busy_timeout=5000`, `PRAGMA cache_size=-20000`, `PRAGMA temp_store=MEMORY`
  - `production-v3` mein composite indexes `(course_id, subject_id, status)` aur `(chat_id, msg_id)` lookups ko instant rakhte hain.
- **In-Memory Response Cache + ETag + Gzip (`response-cache.ts`):**
  - `/api/v2/home`, folder trees aur analytics responses par short-TTL in-memory cache + weak/strong `ETag` (`304 Not Modified`) aur `gzip` compression.
  - Kisi bhi admin edit, staging publish, unlive, ya ingest write par cache **turant invalidate** hoti hai (zero stale data risk).
- **Lean RAM Tuning (512 MB – 1 GB VPS Friendly):**
  - `MALLOC_ARENA_MAX=2` + `node --max-old-space-size=160` memory fragmentation rokta hai.
  - `PP_FSTREAM=0` (classic range-request streaming) Chrome/mobile video seeking hangs avoid karta hai.
- **Fast Admin Panel (`admin-web/static/index.html`):**
  - Heavy tabs (Reader Bots & Staging, Analytics, Broken Videos, Backup/Logs) **lazy-load** hote hain — sirf tab kholne par API call hoti hai.
  - Skeleton loaders, instant search/filter, pagination, aur 390px mobile screen par zero horizontal overflow.
  - API base URL hardcoded nahi hai: generated runtime config (`window.__RB_CONFIG__.apiBase`) ya same-origin (`""`) default use karta hai, jisse clone aur preview deploys zero code-edit ke chalte hain.

---

## 7. Complete `.env.example` & Har Environment Variable Ka Explanation

> **Security Rule:** `.env` file ko **kabhi bhi Git mein commit na karein** (`.gitignore` mein rakhein). Neeche sirf safe placeholders hain.

```dotenv
# Copy locally to .env. Placeholder fields are deliberately empty; never commit a filled .env file.
NODE_ENV=production
PORT=8080
DATA_DIR=./data
SITE_NAME="Rojgar Bull"
SITE_TAGLINE="Competitive Exam Preparation"
SITE_LOGO_URL=
ADMIN_TITLE="Rojgar Bull Admin"
# Optional external frontend URLs; leave blank for same-origin hosting.
API_BASE_URL=
VITE_API_BASE_URL=
VITE_SITE_NAME="Rojgar Bull"
VITE_SITE_TAGLINE="Competitive Exam Preparation"
VITE_SITE_LOGO_URL=
ADMIN_URL=
CORS_ORIGINS=
ADMIN_ORIGINS=
# Generate password hash with npm run admin:hash; enter password in a local terminal only.
ADMIN_PASSWORD_HASH=
# Independent strong random values, kept only in the runtime secret store.
ADMIN_SESSION_SECRET=
STREAM_HMAC_SECRET=
PP_PREVIEW=1
PP_ENABLE_TELEGRAM=0
TELEGRAM_POLLING_MODE=off
TELEGRAM_BOT_TOKEN=
TELEGRAM_API_ID=
TELEGRAM_API_HASH=
TELEGRAM_PRIVATE_CHANNEL_ID=
TELEGRAM_OWNER_ID=
TELEGRAM_ADMIN_IDS=
TELEGRAM_OWNER_ONLY=1
TELEGRAM_WEBHOOK_SECRET=
TELEGRAM_LOCAL_API_ROOT=
# Register the variable NAME (not its value) in the Reader Bots tab.
TELEGRAM_READER_EXAMPLE_TOKEN=
# Only for relay mode (the existing bot sends signed forwarded updates and heartbeats).
TELEGRAM_READER_EXAMPLE_RELAY_SECRET=
# Classic byte-range playback; leave 0 (the optional experimental mux can regress seeks).
PP_FSTREAM=0
```

### Variables ka kaam

- `PORT`, `DATA_DIR`: backend ka port aur persistent data folder. Har clone ka alag absolute data folder use karo. `NODE_ENV=production` compiled assets serve karta hai.
- `SITE_NAME`, `SITE_TAGLINE`, `SITE_LOGO_URL`: backend ki public branding. DB settings default values ko replace karti hain; explicit env override sabse pehle aata hai. `VITE_SITE_*` first paint ka static fallback hai. `ADMIN_TITLE` admin shell title hai.
- `API_BASE_URL`, `VITE_API_BASE_URL`, `SITE_URL`: external API ka HTTPS origin, respectively admin aur user build ke liye. Same-origin par blank rakho. `SITE_URL` admin ka learner-site link hai. `ADMIN_URL` bot se khulne wala HTTPS admin link hai; `ADMIN_ORIGINS` aur `CORS_ORIGINS` mein trusted origins comma-separated.
- `ADMIN_PASSWORD_HASH`: `npm run admin:hash` se bana salted verifier. `ADMIN_SESSION_SECRET` aur `STREAM_HMAC_SECRET` alag random runtime values hain. Secrets kabhi browser build, env example ya git mein mat daalo.
- `PP_PREVIEW`, `PP_ENABLE_TELEGRAM`, `TELEGRAM_POLLING_MODE`: preview mein Telegram networking/ingest off (`1/0/off`); deliberate live cutover mein `0/1/polling` ya secret-protected `webhook`. Startup doosra webhook delete nahi karta. `PP_FSTREAM=0` classic Range streaming select karta hai.
- `TELEGRAM_BOT_TOKEN`, `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`: configured Main Bot aur permitted storage-channel playback ke credentials. `TELEGRAM_PRIVATE_CHANNEL_ID`: apna private storage channel jahan Main Bot aur publishing helpers ko proper access ho. `TELEGRAM_OWNER_ID`, `TELEGRAM_ADMIN_IDS`: trusted Telegram identities, frontend credentials nahi. `TELEGRAM_OWNER_ONLY=1` recommended. `TELEGRAM_WEBHOOK_SECRET`: opt-in signed webhook mode ke liye. `TELEGRAM_LOCAL_API_ROOT`: optional trusted local Bot API service.
- `TELEGRAM_READER_EXAMPLE_TOKEN` jaise variables: Reader Bots tab mein sirf variable ka naam enter karo. `*_RELAY_SECRET` same stem ke liye strong shared HMAC secret hai; separate receiver ke process secret store mein bhi set karo.
- Optional capacity tuning, normally unnecessary: `PP_XFF_HOPS`, `PP_MAX_CONN`, `PP_MAX_STREAMS`, `PP_RSS_SHED_MB`, `PP_DISK_CACHE_GB`, `PP_TG_CONC`, `PP_MTMEDIA_MAX`, `PP_READAHEAD_CHUNKS`, `PP_RL_API`, `PP_RL_MINT`, `PP_RL_STREAMS`, `PP_RL_STREAM_REQ`, `PP_RL_THUMB`, `PP_RL_TRACK`, `PP_NEWUSER_PER_IP_H`, `PP_TICKET_TTL_SEC`, `PP_WARM_KEEP`, `PP_WARM_NEWEST`, `PP_FSTREAM_WINDOW_KB`, `PP_FRAG_INDEX_MAX`, `PP_FRAG_RAM_MB`, `RAM_CHUNK_CACHE_MAX`, `PINNED_CHUNKS_MAX`, `RAM_FULL_VIDEO_MAX`, `MALLOC_ARENA_MAX`.

### Local passwords/secrets set karna

- `npm run admin:hash` apne terminal par chalao. Password screen/command history mein echo nahi hota. Output ko locally `.env` ke `ADMIN_PASSWORD_HASH` mein single quotes ke andar rakho.
- `openssl rand -hex 32` do baar: separate `ADMIN_SESSION_SECRET` aur `STREAM_HMAC_SECRET`. Ek codebase clone ho sakta hai, credentials clone mat karo.
- `npm run check:env` missing keys ka sirf naam batata hai; values print nahi karta. Runtime credentials kabhi README, build, deploy archive ya log mein mat bhejo. `DATA_DIR`, backups aur runtime logs access-restricted rakho.

---

## 8. Local Setup, Build & Test (Node 22+, Express, Vite, SQLite, ffmpeg)

### Step 1: System Prerequisites (Ubuntu 22.04/24.04 ya Debian 12)

> **CRITICAL:** Backend built-in `node:sqlite` (`DatabaseSync`) use karta hai — **Node.js v22.5+** (recommended **v22 LTS**, e.g. `v22.22+` / `v22.23+`) zaroori hai. Node 18 ya Node 20 par server start nahi hoga!

```bash
# 1. OS packages + ffmpeg install karein
sudo apt-get update && sudo apt-get install -y curl git build-essential ffmpeg

# 2. Node.js 22 LTS install karein (NodeSource)
curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash -
sudo apt-get install -y nodejs

# 3. Versions verify karein
node -v        # v22.5.0 ya usse upar hona chahiye
ffmpeg -version | head -n 1
node -e "const { DatabaseSync } = require('node:sqlite'); console.log('node:sqlite OK');"
```

### Step 2: Repo Clone, Dependencies & `.env`

```bash
git clone https://github.com/scolerbitesorg-lgtm/Padhai-path-.git rojgarbull
cd rojgarbull
# Agar production-v3 branch par hain:
git checkout production-v3

npm ci
cp .env.example .env
mkdir -p ./data
# Ab .env edit karke apne real local values bhar dein (DATA_DIR=./data, secrets, bot token)
nano .env
```

### Step 3: Build, Test & Run (`production-v3` Workflow)

```bash
# 1. Full build (User Web Vite dist + Backend bundle + Admin config/assets)
npm run build:all

# 2. Automated test suite chalayein (ingest, staging, watchdog auto-unlive, cache)
npm test

# 3. Production server start karein (lean memory cap ke saath)
MALLOC_ARENA_MAX=2 NODE_OPTIONS="--max-old-space-size=160" npm start
```

*(Agar standalone CJS bundle manual build karna ho to:)*
```bash
npm run build
npx esbuild server.ts --bundle --platform=node --format=cjs --target=node22 --outfile=server.cjs
MALLOC_ARENA_MAX=2 node --max-old-space-size=160 server.cjs
```

### Step 4: Local Smoke Verification

```bash
# Server health check
curl -s http://127.0.0.1:8080/api/health
# Expected: {"ok":true,...}

# Public home catalog check
curl -s http://127.0.0.1:8080/api/v2/home | head -c 300
```

---

## 9. Same Code Se 2nd Identical Website Kaise Banayein (Isolated Clone Guide)

`production-v3` ko 100% env/DB-driven banaya gaya hai taaki aap **same repository** se 5 minute mein dusri brand/coaching website launch kar sakein — bina purani site ka data ya bot tode.

### Strict Isolation Checklist (Ek Bhi Step Skip Na Karein!)

| Item | Main Site (`Rojgar Bull`) | 2nd Cloned Site (Example: `Exam Bull`) | Kyun Zaroori Hai? |
| :--- | :--- | :--- | :--- |
| **Directory / Repo Copy** | `/home/ubuntu/rojgarbull` | `/home/ubuntu/exambull` | Clean separate deploys |
| **Port** | `PORT=8080` | `PORT=8081` (agar same VPS par ho) | Port clash rokne ke liye |
| **Data Folder (`DATA_DIR`)** | `/home/ubuntu/rojgarbull-data` | `/home/ubuntu/exambull-data` | Alag `pp2.sqlite` & `ppan.sqlite` |
| **Branding Env** | `SITE_NAME="Rojgar Bull"` | `SITE_NAME="Exam Bull"`, `ADMIN_TITLE="Exam Bull Admin"` | UI header & titles auto-update |
| **Main Bot Token** | `@MainBot1` token | **NAYA `@BotFather` Bot Token!** | Same token -> `409 Conflict` crash |
| **Reader Bot Tokens** | `TELEGRAM_READER_1_TOKEN` (Site 1) | **NAYE** Reader Bot tokens (Site 2) | Same token -> polling conflict |
| **Storage Channel** | Channel A (`-100...A`) | **NAYA** Private Channel B (`-100...B`) | Videos mix na hon |
| **Security Secrets** | Site 1 HMAC/Session/Hash | **NAYE** fresh `STREAM_HMAC_SECRET`, `ADMIN_SESSION_SECRET`, `ADMIN_PASSWORD_HASH` | Cross-site token reuse block |
| **CORS / Admin Origins** | Site 1 domains | Site 2 domains (`CORS_ORIGINS`, `ADMIN_ORIGINS`) | Browser CORS security |

### Clone Launch Commands (Same VPS ya Naye VPS Par)

```bash
# 1. Fresh folder mein clone karein
git clone https://github.com/scolerbitesorg-lgtm/Padhai-path-.git exambull
cd exambull && git checkout production-v3
npm ci

# 2. Separate DATA_DIR banayein
mkdir -p /home/ubuntu/exambull-data

# 3. Fresh .env banayein (naye secrets, naya bot token, naya channel, naya PORT, naya SITE_NAME)
cp .env.example .env
nano .env

# 4. Build + Test + Run (PM2 / systemd mein alag service naam se, e.g. exambull-api)
npm run build:all
npm test
pm2 start npm --name "exambull-api" -- start
pm2 save
```

---

## 10. Free & Low-Cost Hosting Guide (Official Verified Rules & Caveats)

> **Important Honest Reality Check:** **Koi bhi free hosting "permanent" ya lifelong guaranteed nahi hoti.** Cloud providers apni free-tier limits, eligibility rules aur idle policies kabhi bhi change kar sakte hain. Hamesha apna regular off-box SQLite backup (Section 11) rakhein.

### Option A: Backend VPS — Oracle Cloud Always Free (Verified Rules as of Dec 2026)

Oracle Cloud Always Free backend (Node 22 + SQLite + ffmpeg + Bot polling) ke liye strong free option hai, par in **official restrictions** ko dhyan mein rakhein (Source: Oracle Official Docs):
- **Compute Quotas:**
  - **Arm Ampere A1 (`VM.Standard.A1.Flex`):** **1,500 OCPU hours + 9,000 GB hours / month** free (yeh **2 OCPUs + 12 GB RAM** ke barabar hai, 1 ya 2 instances mein split kar sakte hain — *purani 4 OCPU / 24 GB limit ab nahi hai*).
  - **AMD Micro (`VM.Standard.E2.1.Micro`):** 2 instances tak, 1/8 OCPU + 1 GB RAM, 50 Mbps internet bandwidth (sirf 1 availability domain mein).
- **Storage & Bandwidth:** 200 GB total Always Free Block Volume (minimum **47 GB** per boot volume) + **10 TB/month** outbound data transfer.
- **Account & Region Rules:**
  - Signup par **credit/debit card identity verification** lagti hai (verification hold refundable hota hai, jab tak aap Paid/PAYG upgrade na karein).
  - Always Free resources sirf aapke **Home Region** mein chalte hain; kayi regions mein Ampere A1 capacity temporarily "Out of host capacity" dikha sakti hai.
  - Outbound TCP **port 25** (email) default blocked hai.
- **CRITICAL — 7-Day Idle Reclamation Policy:**
  - Oracle idle Always Free VMs ko **reclaim (stop/delete)** kar sakta hai agar lagatar **7 din** tak: 95th-percentile CPU < 20%, Network < 20%, aur (A1 shapes par) Memory < 20% rahe!
  - Isliye hamesha off-box backup rakhein aur active traffic/monitoring check karte rahein.

#### Oracle Ubuntu VPS Par Backend Service (`systemd`) Setup

```bash
# /etc/systemd/system/rojgarbull.service
sudo tee /etc/systemd/system/rojgarbull.service > /dev/null <<'EOF'
[Unit]
Description=Rojgar Bull Backend (Node 22)
After=network.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/rojgarbull
EnvironmentFile=/home/ubuntu/rojgarbull/.env
Environment=MALLOC_ARENA_MAX=2
Environment=NODE_OPTIONS=--max-old-space-size=160
ExecStart=/usr/bin/npm start
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now rojgarbull
sudo systemctl status rojgarbull
```

---

### Option B: HTTPS Exposure — Caddy Direct HTTPS (Video Best) vs Cloudflare Tunnel (`cloudflared`)

#### 1. Recommended for Heavy Video Streaming: **Caddy + Let's Encrypt Direct HTTPS**
Agar aapke VPS ke paas public IP aur apna domain (`api.yourdomain.com` -> A record pointing directly to VPS IP, **Cloudflare proxy OFF / DNS-only**) hai, to **Caddy** best choice hai:
```bash
sudo apt-get install -y caddy
sudo tee /etc/caddy/Caddyfile > /dev/null <<'EOF'
api.yourdomain.com {
    reverse_proxy 127.0.0.1:8080
}
EOF
sudo systemctl reload caddy
```
*(Port 80 & 443 VPS firewall / Oracle VCN Security List mein open honi chahiye. Caddy auto-HTTPS renew karta hai aur video streaming direct VPS se jati hai.)*

#### 2. Cloudflare Tunnel (`cloudflared`) with Custom Hostname — Verified Rules & Video Caveat
Cloudflare Tunnel (Zero Trust Free plan par included) tab useful hai jab VPS NAT ke peeche ho ya aap public ports (80/443) open nahi karna chahte:
- **Prerequisites (Official Cloudflare Docs):**
  1. Ek free Cloudflare account.
  2. **Custom Hostname ke liye apna domain Cloudflare DNS par hona zaroori hai** (Cloudflare `<UUID>.cfargotunnel.com` par CNAME banata hai).
  3. Server se Cloudflare ke liye outbound **port 7844** reachable hona chahiye.
- **Quick Tunnels (`cloudflared tunnel --url http://localhost:8080`):**
  - Account/domain ke bina temporary `*.trycloudflare.com` URL milta hai — **sirf local dev/testing ke liye**; process rukte hi URL mar jata hai (production ke liye nahi).
- **Named Tunnel Setup (Custom Hostname):**
  1. Cloudflare Dashboard -> **Networking > Tunnels** -> **Create Tunnel** (e.g. `rojgarbull-api`).
  2. Server par Cloudflare ka install command run karein (`cloudflared service install <TUNNEL_TOKEN>`).
  3. **Public Hostname** add karein: `api.yourdomain.com` -> Service `http://localhost:8080`.
- **CRITICAL Video Streaming Caveat (Cloudflare Service-Specific Terms):**
  - Official Cloudflare Application Services Terms ke mutabiq, Free/Pro/Business plans par Cloudflare CDN ka use video ya disproportionate large media files serve karne ke liye restricted hai (bina Cloudflare Stream/R2 paid services ke), aur Cloudflare access limit/disable kar sakta hai.
  - **Practical Advice:** Admin Panel / JSON APIs / testing ke liye Cloudflare Tunnel badhiya hai, par **heavy video streaming** ke liye direct VPS HTTPS (**Caddy + Let's Encrypt**, DNS-only / grey cloud) use karna safest aur compliant rehta hai!

---

### Option C: Frontends (User Web & Admin Panel) — Vercel Hobby vs Self-Host on Same VPS

#### 1. Vercel Hobby (Free) — Verified Eligibility & Limits (Official Vercel Docs)
- **Strict Eligibility Rule (Vercel Terms of Service):**
  - Vercel Hobby plan **SIRF personal aur non-commercial projects ke liye free hai** (*"You shall only use the Services under a Hobby plan for your personal or non-commercial use"*).
  - Agar Rojgar Bull commercial/paid/ad-monetized platform ban jaye, to **Vercel Pro** upgrade karna hoga **ya** frontends ko apne VPS se serve karna hoga.
- **Included Monthly Hobby Allowances:**
  - 100 GB Fast Data Transfer, 10 GB Fast Origin Transfer, 1,000,000 CDN Requests, 1,000,000 Function Invocations, 4 CPU-hrs Active CPU, 360 GB-hrs Provisioned Memory, 100 deployments/day, 50 domains/project.
- **Pause & Fair Use Rules:**
  - Limit cross hone par Vercel Hobby team ko **pause** kar sakta hai (normally 30 din ka wait, aur apne aap resume nahi hota).
  - Fair Use policy **media hosting / hot-linking / video proxy** ko sakht mana karti hai — isliye video stream HAMESHA seedha Express VPS backend ko hit kare, Vercel Functions ko nahi!

#### 2. Alternative (Zero Commercial Restriction & Simpler): Serve Static Frontends from VPS
Aap built `dist/` (User Web) aur `admin-web/static/` (Admin Panel) ko seedha apne VPS ke Express/Caddy se same-origin serve kar sakte hain — isse zero CORS headache, zero Vercel commercial restriction, aur zero extra vendor dependency!

### Option D: Low-Cost Paid VPS (Full Commercial Freedom)
Agar Oracle card verification ya A1 capacity/idle rules se tension nahi chahiye, to **₹350–₹500/month** ka koi bhi Linux VPS (e.g. Hetzner / Indian UPI VPS, 2 GB RAM + 20–40 GB SSD) lekar Node 22 + Caddy + SQLite + ffmpeg ek saath chalana sabse reliable production setup hai.

---

## 11. Backup, Restore & Preview-to-Live Promotion Playbook

**Release hold:** Preview seed ek public metadata copy hai, production backup nahi. Cutover se pehle authorized live host par `node scripts/backup-catalog.mjs <live-db> <new-private-backup>` run karo. `integrity=ok`, expected item counts, aur safe separate copy verify karo; existing media/artwork, admin DB aur runtime config separately secure karo. Real playback, seek, authorized upload and reader health ko independent pilot mein verify karo. Agar full backup ya pilot check missing ho, live app aur Vercel production ko unchanged rakho.


### A. Safe Online SQLite Backup (WAL-Safe!)

> **WARNING:** Jab server chal raha ho to kabhi sirf `cp pp2.sqlite backup.sqlite` mat karna! WAL mode mein latest writes `pp2.sqlite-wal` file mein hote hain — simple `cp` se corrupted ya adhura backup ban sakta hai.

**Method 1: Admin Panel 1-Click Backup (`production-v3`):**
- Admin Panel -> **Backup / Logs** tab -> **Download Backup** (`GET /api/admin/v3/backup`) -> clean snapshot download ho jayega.

**Method 2: Verified Node 22+ `VACUUM INTO` Online Snapshot (Zero Downtime):**
```bash
# Run on VPS (creates clean single-file consistent backup even while server is running)
TS=$(date +%Y%m%d-%H%M%S)
BACKUP_DIR="/home/ubuntu/backups/$TS"
mkdir -p "$BACKUP_DIR"

node -e "
const { DatabaseSync } = require('node:sqlite');
for (const name of ['pp2.sqlite', 'ppan.sqlite']) {
  const src = process.env.DATA_DIR + '/' + name;
  const dst = '$BACKUP_DIR/' + name;
  if (!require('fs').existsSync(src)) continue;
  const db = new DatabaseSync(src);
  db.exec(\"VACUUM INTO '\" + dst.replace(/'/g, \"''\") + \"'\");
  db.close();
  console.log('Backed up:', dst);
}
"
```
*(In backups ko weekly Google Drive / R2 / apni local machine par download karke off-box copy zaroor rakhein.)*

### B. Safe Restore Procedure

```bash
# 1. Pehle server stop karein (data corruption rokne ke liye)
sudo systemctl stop rojgarbull

# 2. Purane DB + WAL/SHM files ko safe folder mein move karein
mv "$DATA_DIR/pp2.sqlite"* /tmp/old-db-backup/ 2>/dev/null || true
mv "$DATA_DIR/ppan.sqlite"* /tmp/old-db-backup/ 2>/dev/null || true

# 3. Clean backup copy karein
cp /home/ubuntu/backups/<TIMESTAMP>/pp2.sqlite "$DATA_DIR/pp2.sqlite"
cp /home/ubuntu/backups/<TIMESTAMP>/ppan.sqlite "$DATA_DIR/ppan.sqlite"

# 4. Server start karein aur verify karein
sudo systemctl start rojgarbull
curl -s http://127.0.0.1:8080/api/health
```

### C. Preview-to-Live Promotion Checklist (Zero-Downtime & Zero-409)

1. **Preview Build & Verification (Live Untouched):**
   - Preview par `PP_PREVIEW=1`, `PP_ENABLE_TELEGRAM=0`, `TELEGRAM_POLLING_MODE=off` rakhein taaki live bot ke saath `409 Conflict` na ho.
   - Confirm karein: `npm test` 100% pass, `npm run build:all` clean, preview `/api/health` = `200 OK`, `/api/v2/home` mein saare courses & thumbnails sahi, Admin Panel 390px mobile par bina horizontal overflow ke open hota hai, aur video seek smoothly chalta hai.
   - Secret-leak check: `git diff` aur `.env.example` mein koi real token, hash, ya secret value nahi honi chahiye.
2. **Pre-Promotion Backup:**
   - Live `DATA_DIR` (`pp2.sqlite`, `ppan.sqlite`, uploads) ka fresh `VACUUM INTO` backup lein (Step A above).
3. **Cutover (Single Polling Instance Rule):**
   - Agar naye server/host par migrate kar rahe hain:
     1. Naye server par `PP_PREVIEW=1`, `PP_ENABLE_TELEGRAM=0`, `TELEGRAM_POLLING_MODE=off` ke saath start karke `/api/health` aur `/api/v2/home` test karein.
     2. **Purane live server ko STOP karein** (ya usmein polling off karein).
     3. Ab naye live server par `PP_PREVIEW=0`, `PP_ENABLE_TELEGRAM=1` aur `TELEGRAM_POLLING_MODE=polling` set karke restart karein (is tarah kabhi 2 instances ek saath poll nahi karenge -> zero `409 Conflict`).
   - Agar same server par branch update kar rahe hain: `git pull`, `npm ci`, `npm run build:all`, `npm test`, `sudo systemctl restart rojgarbull`.
4. **Post-Cutover Smoke Test & Rollback:**
   - Check `GET /api/health`, `GET /api/v2/home`, 1 live video playback + seek, Admin login, aur Telegram `/start` / `/menu`.
   - Agar kuch bhi gadbad lage to turant purana git commit checkout karke + Step B backup restore karke restart karein.

---

## 12. Admin Panel, API Contract & Bot Command Cheat-Sheet

### Main Bot Commands (Owner / Admin Only)
- `/start`, `/menu`, `/panel` — Owner interactive menu & quick actions (secret-agent mode: groups mein normal members ko clutter nahi dikhta).
- `/sync` — Permitted configured sources / catalog sync trigger.
- **Inline Approval Actions (`production-v3`):** Reader Bot batch alert ke saath **Publish**, **Preview**, **Unlive**, **Discard**, aur watchdog recovery ke baad **Re-Live** buttons.

### Core Public & Existing Admin Routes
- `GET /api/health` — Server health status.
- `GET /api/v2/home` — Public homepage catalog (cached + ETag).
- `GET /api/v2/n/:id`, `/api/v2/f/:id`, `/api/v2/i/:id`, `/api/v2/q`, `/api/v2/th/:id` — Nodes, folders, items, search, thumbnails.
- `POST /api/media/session` & `GET /api/media/stream/:opaqueId` — Signed HMAC media streaming.
- `POST /api/admin/login` — Admin authentication (`scrypt` + HMAC session token).
- `GET /api/admin/v2/overview`, `/node`, `/items`, `/folders`, `POST /api/admin/v2/op` — Content tree management.

### `production-v3` Authenticated Admin API Contract (`pp3.ts` + Admin UI)
*(Neeche ki Admin routes Owner role aur CORS/origin validation maangti hain. Backup mein catalog/config hai, auth/analytics/reader credentials nahi.)*

| Method & Route | Request / Response Shape | Kaam |
| :--- | :--- | :--- |
| `GET /api/admin/v3/readers` | `-> { ok, readers, batches, sources }` | Saare Reader Bots (health status, masked/env ref only), Staged/Live/Unlive Batches, aur allowlisted sources |
| `POST /api/admin/v3/readers` | `{ label, tokenEnv, chatIds, heartbeatSeconds, staleSeconds, mode?, role?, teamUserId? }` | Naya Reader Bot register karein (sirf `tokenEnv` env-var name, kabhi raw token nahi!) |
| `POST /api/admin/v3/readers/:id` | `{ action: "pause" \| "resume" \| "check" }` | Reader Bot ko pause, resume, ya instant health-check karein |
| `GET /api/admin/v3/batches/:id` | `-> { ok, batch, items }` | Kisi specific Staged/Live/Unlive Batch ki poori video list dekhein |
| `POST /api/admin/v3/batches/:id` | `{ action: "publish" \| "unlive" \| "discard" \| "relive" }` | 1-click Publish to Web, Unlive (hide safely), Discard, ya Recovery ke baad Manual Re-Live |
| `GET /api/admin/v3/activity` | `-> { ok, events }` | Watchdog alerts, ingest logs aur recent errors dekhein |
| `GET /api/admin/v3/backup` | Clean DB / JSON snapshot download | Admin Panel se 1-click safe backup |

### Purane owned-channel videos — official export workflow

Telegram Desktop mein **apne** channel ka **Export chat history → JSON** select karo, aur videos/documents include karo. Branch ka [offline archive planner](tools/archive/README-HINGLISH.md) selected export ki local files validate karta hai. Dry-run first; report ko review karke authorized videos Main Bot ke private chat mein forward ya upload karo. Staged list approve kare bina kuch live nahi hoga. Protected files aur fields unavailable through public Bot API ko bypass nahi kiya jaata.

### Team Admin Bots (Reader se alag)

Owner Admin → Reader Bots mein `Team admin`, dedicated `Polling`, team member ki numeric Telegram user ID aur named token select kare. Bot same token se kahin aur poll nahi hona chahiye. Assigned member us bot ke saamne apni DM mein authorized video send kare; application us user ID, bot aur batch ko match karta hai. Team member apne batch ki preview aur publish kar sakta hai, doosre team members ke batch nahi. Main Owner Bot aur Owner Admin Panel har batch dekhte/manage karte hain; audit mein approval ka team label aur Telegram ID ya owner action attribution recorded hota hai. Media storage channel permissions separate se set karein.

Reader-bot auto-unlive sirf actual access/delivery health failure ya disabling par lagta hai; quiet chat healthy hai. Team-admin published work helper-watchdog se automatically unlive nahi hota; owner manually manage karta hai. Public catalog mein Telegram identities ya source IDs nahi jaate.

### Existing bot integration example (optional, no second poller)

Record `mode: "relay"` for the helper, with `<STEM>_TOKEN` and `<STEM>_RELAY_SECRET` in independent secret stores. The relay sends only owner-approved updates from the existing receiver, plus a heartbeat (e.g. every 30s; choose a threshold longer than two expected heartbeats). Keep the existing app's Telegram handlers as-is:

```js
import { makeReaderRelay } from './scripts/reader-relay.mjs';
const relay = makeReaderRelay({
  origin: process.env.ROJGAR_API_ORIGIN,
  readerId: process.env.ROJGAR_READER_ID,
  secret: process.env.TELEGRAM_READER_EXAMPLE_RELAY_SECRET,
});
// Call from your bot receiver after source permission checks:
// await relay.signedUpdate(theDeliveredTelegramUpdate);
// Call every 30 seconds from the existing process:
// await relay.heartbeat();
```

The receiving route `POST /api/v3/reader-events/:id` verifies signature, timestamp, replay, reader and chat scope. If Telegram didn't deliver the old or other-bot message, relay cannot fetch it. Use the authorized forward/upload route instead. Never send a fake Telegram event, send protected content, or use somebody else's token.

---

## 13. Common Troubleshooting (409 Conflict, Node 22, ffmpeg, Watchdog, CORS)

| Problem / Error | Asli Wajah | Exact Fix |
| :--- | :--- | :--- |
| **Telegram `409 Conflict: terminated by other getUpdates request`** | Same `TELEGRAM_BOT_TOKEN` (ya same Reader Bot token) 2 servers / preview + live / local + VPS par ek saath polling kar raha hai, ya purana webhook set hai. | 1) Preview / local dev par `PP_PREVIEW=1`, `PP_ENABLE_TELEGRAM=0`, `TELEGRAM_POLLING_MODE=off` rakhein.<br>2) Confirm karein sirf **EK** live process us token ko poll kar raha hai.<br>3) Webhook clear karne ke liye Telegram `deleteWebhook` call karein. |
| **`Cannot find module 'node:sqlite'`** | Server par Node 18 ya Node 20 installed hai. | Node.js **v22.13+** (recommended v22 LTS) install karein (`node -v` check karein). |
| **MPEG-TS (`.ts`) video play nahi ho raha ya Chrome mein seek hang ho raha hai** | OS mein `ffmpeg` missing hai, ya `PP_FSTREAM=1` on hai. | `sudo apt-get install -y ffmpeg` install karein aur `.env` mein `PP_FSTREAM=0` rakhein. |
| **Dusre bot dwara group mein bheji videos detect nahi ho rahi** | Telegram Bot API ka official rule hai: bots dusre bots ke group messages nahi dekh sakte. | Un videos ko owner/admin se Storage Channel ya apne Bot ko **forward** karwayein, ya approved export/import workflow use karein (Section 4). |
| **Reader Bot ke batches automatically `unlive` ho gaye** | Watchdog ne real health failure detect kiya (revoked token / `401`, bot group se kick / `403`, duplicate poll / `409`, ya manual pause). *(Quiet group / no new messages se unlive NAHI hota!)* | Admin Panel -> **Reader Bots & Staging** -> Activity log mein exact reason dekhein -> fix karke `check`/`resume` chalayein -> healthy hone par batch par **Re-Live** click karein. |
| **Admin login `401` ya sabhi sessions logout ho gaye** | `ADMIN_PASSWORD_HASH` ya `ADMIN_SESSION_SECRET` badal gaya hai, ya `ADMIN_ORIGINS` / `CORS_ORIGINS` match nahi kar raha. | `.env` mein exact `https://...` origin (bina trailing `/` ke) check karein, fresh scrypt hash verify karein, aur dobara login karein. |
| **Oracle Always Free VM stop/reclaim ho gaya ya A1 "Out of capacity"** | 7-day idle reclamation trigger hua (<20% CPU/Net/Mem) ya Home Region mein A1 slots full hain. | Off-box backup se restore karein; A1 unavailable ho to AMD Micro test karein ya ₹350–₹500/mo VPS par move karein. |
| **SQLite `SQLITE_BUSY` ya Disk Full (`ENOSPC`)** | Disk full ho gayi (video cache/logs) ya 2 processes same `DATA_DIR` par chal rahe hain. | `df -h` check karein, `PP_DISK_CACHE_GB` cap karein, confirm karein ek `DATA_DIR` sirf ek backend process use kare. |

---

## 14. Official Verified Sources

*(Sabhi external hosting & platform facts official documentation se verify kiye gaye hain — checked Dec 5, 2026)*

1. **Oracle Cloud Always Free Resources** (Ampere A1 1,500 OCPU hrs / 9,000 GB hrs = 2 OCPU + 12 GB RAM, AMD Micro, 200 GB Block Volume, 10 TB/mo outbound, 7-day Idle Reclamation):
   - `https://docs.oracle.com/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm`
   - `https://www.oracle.com/cloud/free/faq/`
2. **Cloudflare Tunnel (`cloudflared`) & Service-Specific Terms** (Named Tunnel custom hostname requires Cloudflare DNS domain + port 7844; Quick Tunnels `trycloudflare.com` dev-only; CDN video/large-file serving restriction):
   - `https://developers.cloudflare.com/tunnel/get-started/`
   - `https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/`
   - `https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/routing-to-tunnel/dns/`
   - `https://www.cloudflare.com/service-specific-terms-application-services/`
3. **Vercel Hobby Plan, Fair Use & Terms of Service** (Personal/non-commercial eligibility only, 100 GB Fast Data Transfer, pause policy, media hot-linking prohibited):
   - `https://vercel.com/docs/plans/hobby`
   - `https://vercel.com/docs/limits/fair-use-guidelines`
   - `https://vercel.com/legal/terms`
4. **Telegram Bots FAQ** (Bots cannot see messages from other bots regardless of privacy mode; long polling vs webhook rules):
   - `https://core.telegram.org/bots/faq`

---

## 12. StudyStreamo additions (this copy)

Everything below is new in `studystreamo` and covered by `tests/studystreamo.test.mjs`.

| What | Where | Notes |
| :--- | :--- | :--- |
| Caption decides place | `pp2.ts` `stageCatalogAdd` | `Course:` / `Subject:` / `Topic:` / `Title:` create the batch, subject and topic folders once and reuse them, also for helper/reader bots (before only live source chats did this). |
| `#122/963` | `pp2.ts` `parseCaption` | Only the first number is used (ordering, admin gap report). The total is never stored, so 945 to 950 changes nothing. Not shown on the website. |
| Auto publish | `pp3.ts` | `AUTO_PUBLISH=1` or `/autopublish on` (owner). Batches publish about 5 seconds after the last video; team still gets a message and can Discard. Off by default in code, on in `.env.example`. |
| Team roles from Telegram | `people.ts` | `/team`, `/add` (type ID, reply to, or forward a message, then pick the role with buttons), `/remove`, `/mybatch`, `/batch`, `/helperbot`, `/gaps`, `/oldvideos`, `/autopublish`. Owner > admin > teacher > helper. |
| Teachers and helpers | `people.ts`, `pp3.ts` | A teacher registers own batches and own helper bots. Helper bots are reader bots (token only by env name). Notices go to owners, admins, the helper's teacher and the teacher of the course in the caption. A teacher can publish or discard only those batches. `--anon` hides the helper from the teacher. |
| Old videos | `userbot.ts`, `scripts/userbot-login.mjs` | When the bot is added to a chat the owner gets "Read old videos?" (or `/oldvideos <chat id>`). A logged-in owner account reads the chat oldest first and forwards only videos to the bot, which stages and publishes them as usual. Chats with "restrict saving content" are skipped. Needs `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`, `TELEGRAM_USERBOT_SESSION`. |
| Video checks | `detect.ts` | Flags on each video: `no_duration`, `too_short`, `tiny_file`, `low_bitrate`, `oversized`, `no_resolution`, `needs_remux`, `sent_as_file`, `forwarded`. Gap report: `/gaps` in Telegram and `GET /api/admin/v3/gaps` list missing and repeated numbers per course. |

## 13. Multi-server (several identical nodes, one shared Postgres)

Set `DATABASE_URL` and `NODE_URL` on each node. Without `DATABASE_URL` nothing changes.

How it works
- Each node keeps its local SQLite for fast reads. The shared Postgres holds only three small tables: `cl_lease` (who leads), `cl_nodes` (registry and health), `cl_snapshot` (latest catalog snapshot, gzip, written by the leader, pulled by replicas).
- Only the leader runs Telegram polling, the userbot, reader bots, ingest queue and backups. Replicas serve the website, API and video streaming. On a replica, admin writes and webhook calls return 503 with the leader URL (`/api/admin/login` still works, sessions are signed, not stored).
- Failover: a replica takes over when the lease (2.5 x sync interval) expires, after pulling the newest snapshot. A clean stop (SIGTERM) releases the lease at once. Telegram keeps unread bot updates for 24 h, so a short leader gap loses nothing. A new leader may log a brief 409 from Telegram while the old poll ends.
- The DB is used in one short session per node every `CLUSTER_SYNC_MIN` minutes (default 2), slots aligned to the clock. One connection per node at a time, so even 20-connection plans fit many nodes. Failed sessions retry after 30 s, 60 s, ...
- Neon (scale-to-zero, 100 CU-h/month): set `CLUSTER_SYNC_MIN=20`. A 2-minute interval keeps it awake all month and would run out in about 17 days.

Must be identical on all nodes: `STREAM_HMAC_SECRET`, `ADMIN_SESSION_SECRET` (set as env, not left to the per-node `secrets.json`), bot tokens, owner ids. Each node needs its OWN Telegram MTProto session (streaming login per node); sharing one session gives AUTH_KEY_DUPLICATED.

Endpoints
- `GET /api/cluster/self`: live health of this node (leader flag, streams, load, shed, sync status). Does not touch the DB.
- `GET /api/cluster/nodes`: healthy nodes from the shared registry (CORS open).

Routing (free)
- `src/cluster-client.ts` `pickNode(seeds)`: browser picks the fastest healthy node with no server in the middle.
- `worker/router.js`: Cloudflare Worker (free plan, 100k requests/day). Default `MODE=redirect` sends stream/media requests to a node with a 307 and sends admin writes to the leader. Not deployed by this repo.

Limits
- Replicas lag the leader by up to one sync interval plus a push (snapshot is re-sent whole when anything changes). Catalog of ~20k items is about 1 MB gzipped; keep it under about 20 MB.
- Analytics (`ppan.sqlite`) stays per node.
- The Postgres code is tested with pg-mem and a clean-start/lease/failover test suite, checked once against a real Reverhost Postgres 16.16 (lease, snapshot sync, failover handoff).

## 14. Big videos and silent listing

- Videos from 100 MB up to about 1.8 GB stream through MTProto by message id (never the Bot API 20 MB file limit). When `TELEGRAM_USERBOT_SESSION`, `TELEGRAM_API_ID` and `TELEGRAM_API_HASH` are set, that streaming uses the owner account (userbot) instead of the bot. `STREAM_VIA_USERBOT=0` keeps the bot. If the account cannot connect, the node falls back to the bot session (retry after 60 s). The account must be a member of the storage channel. One session works on one process only: with several nodes, set the session on one node and leave it empty on the others (they stream with the bot).
- The userbot also WATCHES new posts in the storage chat and in every ON source (read only, nothing is sent). A video posted there is queued and listed at once. The bot's own channel_post polling does the same and the two never double-list (same chat and message id). Items found by the userbot have no thumbnail until the bot path sees them.
- No bot messages in source or storage chats. The "status line" is now off unless `SRC_STATUS=1` is set on purpose. Owner direct messages (staging, join questions) are unchanged.

## 15. Popularity-ranked video cache (small disks)

The disk cache keeps the most played videos and drops the least played first (a play = a viewer starting the video; counts fade with a 72 h half-life, `PP_POP_HALFLIFE_H`). A new video that nobody plays does not push out popular ones. Play counts are saved in `chunkcache/plays.json` and survive restarts.
- `PP_DISK_CACHE_MB` size limit in MB (or `PP_DISK_CACHE_GB`); default 12 GB, never more than free disk minus the reserve.
- `PP_DISK_RESERVE_MB` space kept free; default 10% of the disk (64 MB to 8 GB). For a 256 MB disk try `PP_DISK_CACHE_MB=120 PP_DISK_RESERVE_MB=40` (the database, logs and remux files need room too).
- `GET /api/admin/cache` (admin login): used / limit MB, hit rate, evictions, top played cached videos. `GET /api/cluster/self` shows `cache.usedMb` and `cache.limitMb`.
