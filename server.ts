import v8 from 'node:v8';
import vm from 'node:vm';
import express from 'express';
import compression from 'compression';
import crypto from 'crypto';
import dns from 'dns';
import fs from 'fs';
import os from 'os';
import path from 'path';
import zlib from 'zlib';
import { Readable } from 'stream';
import dotenv from 'dotenv';
import telegramPkg from 'telegram';
import type { TelegramClient as TelegramClientType } from 'telegram';
import bigInt from 'big-integer';
import { moovEnd, buildFragIndex, mapRange, type FragIndex } from './fmp4.js';
import { pp2AdmKeysGet, pp2AdmKeyPut, pp2RootRedirect, pp2Mutations, pp2LastMutMs, pp2FreshMs, pp2AppliedKey, pp2HasData, pp2FlushMut, pp2Db, pp2AfterApply, pp2OnChange, pp2Init, pp2HandleUpdate, pp2Lecture, pp2Etag, pp2NewestVideoIds, pp2MemStats, pp2RefreshUserbots, pp2Gate, pp2SiteName, pp2Trim, pp2AdminHostScope, pp2AdminConfigured } from './pp2.js';
import { createTgTokens, createTgDlBot } from './pptgdl.js';
import { createLive } from './live.js';
import { ppBootWarmCount } from './bootwarm';
import { sharedUserbotClient, resetSharedUserbot, isSharedUserbot } from './userbot.js';
import { createCluster, pgConnector, dumpDb, applyDb, probeNode } from './cluster.js';
import { ppanAdmKeysSync, ppanOnWatch, ppanInit, ppanVerify, ppanGate, ppanCountError, ppanInvalidateCatalog, ppanTokenFrom, ppanWho } from './ppan.js';
import { ppdlInit, sqliteConn } from './ppdl.js';
import { egressInit, egressTrack, egressSummary } from './ppegress.js';
import { DiskLru, Gate, writeDrain, overloaded, sendBusy, trackStream, boxFacts, effectiveMemBytes, pickDiskReserve, pickDiskCap, LOAD, BUSY_MSG } from './ppspeed.js';
import { spawn, spawnSync } from 'child_process';

// Force IPv4 first so Node.js fetch to api.telegram.org never stalls on unreachable IPv6 (cuts 7s timeout to <200ms)
try {
  dns.setDefaultResultOrder('ipv4first');
} catch {
  // ignore
}

const { TelegramClient, sessions, Api, utils } = telegramPkg;
const { StringSession } = sessions;

dotenv.config();

// ==== Always-on host additions (pdhaipath.sites.tab.bot) ====
// Secrets live in DATA_DIR/secrets.json (0600, never in code/logs) and are loaded into env here.
const BUILD = "hub-v19.1";
const PREVIEW = process.env.PP_PREVIEW === '1';
const telegramEnabled = () => !PREVIEW && process.env.PP_ENABLE_TELEGRAM === '1';
// A download node only needs the MTProto client (not polling/webhook), so PP_DOWNLOAD_NODE=1 enables it on its own.
const mtprotoAllowed = () => !PREVIEW && (process.env.PP_ENABLE_TELEGRAM === '1' || process.env.PP_DOWNLOAD_NODE === '1');
{
  const ce = console.error.bind(console);
  console.error = (...a: any[]) => { try { ppanCountError(); } catch {}
    ce(...a.map(v=> typeof v==='string' ? v.replace(/\b\d{6,}:[A-Za-z0-9_-]{25,}\b/g,'[telegram credential]').replace(/Bearer\s+[^\s,]+/gi,'Bearer [redacted]') : v instanceof Error ? v.name : typeof v==='number' ? v : '[details omitted]'));
  };
}
const DATA_DIR = process.env.DATA_DIR || path.resolve(process.cwd(), 'data');
fs.mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 });
const SECRETS_PATH = path.join(DATA_DIR, 'secrets.json');
const SECRET_ENV_KEYS = [
  'TELEGRAM_BOT_TOKEN',
  'TELEGRAM_API_ID',
  'TELEGRAM_API_HASH',
  'TELEGRAM_ADMIN_IDS',
  'TELEGRAM_OWNER_ONLY',
  'TELEGRAM_PRIVATE_CHANNEL_ID',
  'TELEGRAM_WEBHOOK_SECRET',
  'TELEGRAM_POLLING_MODE',
  'ADMIN_PASSWORD_HASH',
  'ADMIN_SESSION_SECRET',
];
function readSecrets(): Record<string, string> {
  try {
    return JSON.parse(fs.readFileSync(SECRETS_PATH, 'utf-8'));
  } catch {
    return {};
  }
}
function writeSecrets(obj: Record<string, string>) {
  const tmp = SECRETS_PATH + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(obj), { mode: 0o600 });
  fs.renameSync(tmp, SECRETS_PATH);
}
{
  const sec = readSecrets();
  let dirty = false;
  // STREAM_HMAC_SECRET is no longer file-managed: a per-node random value makes cross-node stream tickets fail
  // (403 on every node but the issuer). It is derived from the shared SECRETS_KEY below; drop any stale file value.
  if (sec.STREAM_HMAC_SECRET) {
    delete sec.STREAM_HMAC_SECRET;
    dirty = true;
  }
  if (!sec.TELEGRAM_WEBHOOK_SECRET) {
    sec.TELEGRAM_WEBHOOK_SECRET = crypto.randomBytes(24).toString('hex');
    dirty = true;
  }
  if (dirty) writeSecrets(sec);
  for (const k of SECRET_ENV_KEYS) if (sec[k]) process.env[k] = String(sec[k]);
}
function dataPath(name: string) {
  return path.join(DATA_DIR, name);
}

// Prevent background MTProto / network timeouts from crashing the server
const ppErrSeen = new Map<string, { t: number; n: number }>();
let ppErrWinStart = Date.now(), ppErrWinCount = 0;
/** Logs each distinct error at most once per 10s (a Telegram reconnect storm used to log thousands of stacks). */
function ppLogErr(tag: string, err: any) {
  const msg = String(err?.stack || err?.message || err).slice(0, 400);
  const key = tag + (String(err?.message || err).slice(0, 80));
  const now = Date.now(), e = ppErrSeen.get(key);
  if (now - ppErrWinStart > 60_000) { ppErrWinStart = now; ppErrWinCount = 0; }
  ppErrWinCount++;
  if (ppErrSeen.size > 200) ppErrSeen.clear();
  if (e && now - e.t < 10_000) { e.n++; return; }
  console.error(tag, msg + (e && e.n ? ` (+${e.n} similar suppressed)` : ''));
  ppErrSeen.set(key, { t: now, n: 0 });
}
// Prevent background MTProto / network timeouts from crashing the server
process.on('uncaughtException', (err: any) => { ppLogErr('[uncaughtException]', err); });
process.on('unhandledRejection', (reason: any) => { ppLogErr('[unhandledRejection]', reason); });

const PORT = Number(process.env.PORT) || 3000;
// Cluster-shared stream tickets: derive the HMAC secret from SECRETS_KEY (or ADMIN_SESSION_SECRET), which every
// node already shares for ss_secrets, so all nodes sign and verify identically. Any per-node STREAM_HMAC_SECRET in
// env or data/secrets.json is deliberately overridden when a shared key exists — drift there is exactly the 403 bug.
const STREAM_HMAC_SECRET = (process.env.SECRETS_KEY || process.env.ADMIN_SESSION_SECRET)
  ? crypto.createHash('sha256').update('studystreamo-stream-hmac-v1:' + (process.env.SECRETS_KEY || process.env.ADMIN_SESSION_SECRET)).digest('hex')
  : process.env.STREAM_HMAC_SECRET || 'pp_ultra_shield_secret_9948271625_v3';
process.env.STREAM_HMAC_SECRET = STREAM_HMAC_SECRET;

const rawApiRoot = (process.env.TELEGRAM_LOCAL_API_ROOT || '').trim();
const TELEGRAM_LOCAL_API_ROOT =
  rawApiRoot.startsWith('http://') || rawApiRoot.startsWith('https://')
    ? rawApiRoot.replace(/\/+$/, '')
    : 'https://api.telegram.org';

const CONFIG_CACHE_PATH = dataPath('.tg-bot-runtime.json');
const SYNCED_LECTURES_CACHE_PATH = dataPath('.tg-synced-lectures.json');
const SYNCED_PDFS_CACHE_PATH = dataPath('.tg-synced-pdfs.json');
const MTPROTO_SESSION_PATH = dataPath('.tg-mtproto-session.txt');

// Clean up any old disk cache directory so deleted videos NEVER remain saved on disk
const OLD_VIDEO_DISK_CACHE_DIR = '/tmp/tg_video_cache';
try {
  if (fs.existsSync(OLD_VIDEO_DISK_CACHE_DIR)) {
    fs.rmSync(OLD_VIDEO_DISK_CACHE_DIR, { recursive: true, force: true });
  }
} catch {
  // ignore
}

// No public fallback API pair on this host: Aarav's own api id/hash only.
const DEFAULT_API_ID = Number(process.env.TELEGRAM_API_ID) || 0;
const DEFAULT_API_HASH = String(process.env.TELEGRAM_API_HASH || '').replace(/\s+/g, '');

/**
 * Opaque ID & Stream Ticket Cryptography
 * Ensures zero exposure of Telegram message IDs, file IDs, or channel IDs in frontend / DevTools.
 */
export function makeOpaqueVideoId(messageId: number): string {
  const hash = crypto
    .createHmac('sha256', STREAM_HMAC_SECRET)
    .update(`vid_msg_${messageId}`)
    .digest('hex')
    .slice(0, 18);
  return `v_${hash}`;
}

export function makeLegacySeedVideoId(messageId: number): string {
  const hash = crypto
    .createHmac('sha256', 'pp_ultra_shield_secret_9948271625_v3')
    .update(`vid_msg_${messageId}`)
    .digest('hex')
    .slice(0, 18);
  return `v_${hash}`;
}

export function makeOpaquePdfId(messageId: number): string {
  const hash = crypto
    .createHmac('sha256', STREAM_HMAC_SECRET)
    .update(`pdf_msg_${messageId}`)
    .digest('hex')
    .slice(0, 18);
  return `p_${hash}`;
}

const opaqueAssetToFileId = new Map<string, string>();
export function registerOpaqueAssetId(fileId: string): string {
  const hash = crypto
    .createHmac('sha256', STREAM_HMAC_SECRET)
    .update(`asset_file_${fileId}`)
    .digest('hex')
    .slice(0, 20);
  const opaqueId = `a_${hash}`;
  opaqueAssetToFileId.set(opaqueId, fileId);
  return `/api/media/asset/${opaqueId}`;
}

// Stream tickets (Nov 1 2026): short-lived, exact expiry (default 10 min, PP_TICKET_TTL_SEC).
// The player keeps a long lecture alive with POST /api/media/session/renew (a "lease" on the SAME
// URL, so playback/seek never reloads); a ticket nobody renews dies at its expiry.
const PP_TICKET_TTL_SEC = Math.max(30, Number(process.env.PP_TICKET_TTL_SEC || 600) || 600);
const PP_TICKET_MAX_LIFE_SEC = 8 * 3600; // a renewed ticket still dies 8 h after it was minted
const ppTicketLeases = new Map<string, number>(); // `${opaqueId}|${ticket}` → lease valid until (unix s)
function ppTicketSig(opaqueId: string, exp: number): string {
  return crypto.createHmac('sha256', STREAM_HMAC_SECRET).update(`${opaqueId}:${exp}`).digest('hex').slice(0, 24);
}
export function issueStreamTicket(opaqueId: string, ttlSec = PP_TICKET_TTL_SEC): string {
  const exp = Math.floor(Date.now() / 1000) + Math.max(5, Math.floor(ttlSec));
  return `${exp}.${ppTicketSig(opaqueId, exp)}`;
}
function ppTicketParse(opaqueId: string, ticket: string): number {
  if (!ticket || !ticket.includes('.')) return 0;
  const [expStr, sig] = ticket.split('.');
  const exp = Number(expStr);
  if (!exp || isNaN(exp)) return 0;
  const expected = ppTicketSig(opaqueId, exp);
  if (!sig || sig.length !== expected.length) return 0;
  return crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected)) ? exp : 0;
}
/** Valid until (unix s): the ticket's own expiry or its renewed lease, whichever is later; 0 = invalid. */
function ppTicketValidUntil(opaqueId: string, ticket: string): number {
  const exp = ppTicketParse(opaqueId, ticket);
  if (!exp) return 0;
  const lease = ppTicketLeases.get(`${opaqueId}|${ticket}`) || 0;
  return Math.max(exp, lease);
}
export function verifyStreamTicket(opaqueId: string, ticket: string): boolean {
  return ppTicketValidUntil(opaqueId, ticket) >= Math.floor(Date.now() / 1000);
}
export function renewStreamTicket(opaqueId: string, ticket: string): number {
  const now = Math.floor(Date.now() / 1000);
  const exp = ppTicketParse(opaqueId, ticket);
  if (!exp || ppTicketValidUntil(opaqueId, ticket) < now) return 0; // dead tickets are not revived
  const ttlGuess = PP_TICKET_TTL_SEC;
  if (now - (exp - ttlGuess) > PP_TICKET_MAX_LIFE_SEC) return 0;
  const until = now + PP_TICKET_TTL_SEC;
  ppTicketLeases.set(`${opaqueId}|${ticket}`, until);
  if (ppTicketLeases.size > 50000) {
    for (const [k, v] of ppTicketLeases) if (v < now) ppTicketLeases.delete(k);
  }
  return until;
}
setInterval(() => {
  const now = Math.floor(Date.now() / 1000);
  for (const [k, v] of ppTicketLeases) if (v < now) ppTicketLeases.delete(k);
}, 60_000).unref?.();

interface RuntimeBotConfig {
  botToken: string;
  channelId: string;
  botUsername?: string;
  botFirstName?: string;
  isPollingActive?: boolean;
  lastError?: string | null;
  lastUpdateAt?: string | null;
  defaultCourse?: string;
  defaultSubject?: string;
  defaultTopic?: string;
  botReplyMessageIds?: number[];
}

export interface SyncedTelegramLecture {
  id: string;
  opaqueId?: string;
  courseId: string;
  subjectId: string;
  topicId: string;
  title: string;
  description: string;
  duration: string;
  durationSeconds: number;
  orderIndex: number;
  telegramMessageId: number;
  telegramChatId?: string;
  telegramFileId: string;
  telegramFileHash: string;
  fileSize?: number;
  dcId?: number;
  docId?: string;
  accessHash?: string;
  fileRefB64?: string;
  videoStreamType: 'proxy_botapi' | 'proxy_mtproto' | 'demo_interactive';
  noteTitle: string;
  noteTelegramFileHash: string;
  notePageCount: number;
  noteContentMarkdown: string;
  syncedAt: string;
}

export interface SyncedTelegramPdf {
  id: string;
  opaqueId: string;
  courseId: string;
  subjectId: string;
  topicId: string;
  title: string;
  orderIndex: number;
  telegramMessageId: number;
  telegramChatId?: string;
  telegramFileId: string;
  fileSize?: number;
  syncedAt: string;
}

function cleanEnvValue(val?: string): string {
  if (!val) return '';
  return val.trim().replace(/^["']+|["']+$/g, '').trim();
}

function getBotTokenShortHash(token: string): string {
  if (!token) return '';
  return crypto.createHash('sha256').update(token).digest('hex').slice(0, 12);
}

let inMemoryMtprotoSession = '';
const inMemoryDcAuthKeys: Record<string, string> = {};

function loadRuntimeConfig(): RuntimeBotConfig {
  let saved: Partial<RuntimeBotConfig> = {};
  try {
    if (fs.existsSync(CONFIG_CACHE_PATH)) {
      saved = JSON.parse(fs.readFileSync(CONFIG_CACHE_PATH, 'utf-8'));
    }
  } catch {
    // ignore
  }
  const rawToken = cleanEnvValue(process.env.TELEGRAM_BOT_TOKEN);
  const envToken =
    rawToken && rawToken !== 'YOUR_TELEGRAM_BOT_TOKEN' ? rawToken : '';
  const rawChannel = cleanEnvValue(process.env.TELEGRAM_PRIVATE_CHANNEL_ID);
  const envChannel = /^-100\d+$/.test(rawChannel) ? rawChannel : '';

  // If TELEGRAM_BOT_TOKEN env var was rotated/revoked, clear any old MTProto session cache
  if (envToken && saved.botToken && envToken !== saved.botToken) {
    try {
      inMemoryMtprotoSession = '';
      if (fs.existsSync(MTPROTO_SESSION_PATH)) {
        fs.unlinkSync(MTPROTO_SESSION_PATH);
      }
    } catch {
      // ignore
    }
  }

  return {
    botToken: envToken || saved.botToken || '',
    channelId: envChannel || saved.channelId || '',
    botUsername: saved.botUsername || '',
    botFirstName: saved.botFirstName || 'TeleStream Bot',
    isPollingActive: false,
    lastError: null,
    lastUpdateAt: null,
    defaultCourse: saved.defaultCourse || 'SSC CGL',
    defaultSubject: saved.defaultSubject || 'Maths (गणित)',
    defaultTopic: saved.defaultTopic || 'Percentage',
    botReplyMessageIds: Array.isArray(saved.botReplyMessageIds)
      ? saved.botReplyMessageIds
      : [],
  };
}

function saveRuntimeConfig(cfg: RuntimeBotConfig) {
  try {
    fs.writeFileSync(
      CONFIG_CACHE_PATH,
      JSON.stringify(
        {
          botToken: cfg.botToken,
          channelId: cfg.channelId,
          botUsername: cfg.botUsername,
          botFirstName: cfg.botFirstName,
          defaultCourse: cfg.defaultCourse,
          defaultSubject: cfg.defaultSubject,
          defaultTopic: cfg.defaultTopic,
          botReplyMessageIds: (cfg.botReplyMessageIds || []).slice(-100),
        },
        null,
        2
      ),
      'utf-8'
    );
  } catch {
    // ignore
  }
}

const VIDEO_OVERRIDES_PATH = dataPath('.tg-video-overrides.json');
const PDF_OVERRIDES_PATH = dataPath('.tg-pdf-overrides.json');
const COURSE_BANNERS_PATH = dataPath('.tg-course-banners.json');

interface MediaOverride {
  title?: string;
  courseId?: string;
  subjectId?: string;
  topicId?: string;
}

const videoOverridesMap = new Map<number, MediaOverride>();
const pdfOverridesMap = new Map<number, MediaOverride>();
const courseBannersMap = new Map<string, string>();

function loadOverridesAndBanners() {
  try {
    if (fs.existsSync(VIDEO_OVERRIDES_PATH)) {
      const raw = JSON.parse(fs.readFileSync(VIDEO_OVERRIDES_PATH, 'utf-8'));
      for (const [k, v] of Object.entries(raw || {})) {
        videoOverridesMap.set(Number(k), v as MediaOverride);
      }
    }
  } catch {
    // ignore
  }
  try {
    if (fs.existsSync(PDF_OVERRIDES_PATH)) {
      const raw = JSON.parse(fs.readFileSync(PDF_OVERRIDES_PATH, 'utf-8'));
      for (const [k, v] of Object.entries(raw || {})) {
        pdfOverridesMap.set(Number(k), v as MediaOverride);
      }
    }
  } catch {
    // ignore
  }
  try {
    if (fs.existsSync(COURSE_BANNERS_PATH)) {
      const raw = JSON.parse(fs.readFileSync(COURSE_BANNERS_PATH, 'utf-8'));
      for (const [k, v] of Object.entries(raw || {})) {
        if (typeof v === 'string' && v) {
          // Convert any legacy /api/telegram/photo/:fileId URL to opaque asset URL
          if (v.startsWith('/api/telegram/photo/')) {
            const rawFileId = decodeURIComponent(v.replace('/api/telegram/photo/', ''));
            courseBannersMap.set(k, registerOpaqueAssetId(rawFileId));
          } else {
            courseBannersMap.set(k, v);
          }
        }
      }
    }
  } catch {
    // ignore
  }
}

function saveVideoOverrides() {
  try {
    const obj: Record<string, MediaOverride> = {};
    for (const [k, v] of videoOverridesMap.entries()) {
      obj[String(k)] = v;
    }
    fs.writeFileSync(VIDEO_OVERRIDES_PATH, JSON.stringify(obj, null, 2), 'utf-8');
  } catch {
    // ignore
  }
  scheduleCloudStatePush();
}

function savePdfOverrides() {
  try {
    const obj: Record<string, MediaOverride> = {};
    for (const [k, v] of pdfOverridesMap.entries()) {
      obj[String(k)] = v;
    }
    fs.writeFileSync(PDF_OVERRIDES_PATH, JSON.stringify(obj, null, 2), 'utf-8');
  } catch {
    // ignore
  }
  scheduleCloudStatePush();
}

function saveCourseBanners() {
  try {
    const obj: Record<string, string> = {};
    for (const [k, v] of courseBannersMap.entries()) {
      obj[k] = v;
    }
    fs.writeFileSync(COURSE_BANNERS_PATH, JSON.stringify(obj, null, 2), 'utf-8');
  } catch {
    // ignore
  }
  scheduleCloudStatePush();
}

loadOverridesAndBanners();

const botState: RuntimeBotConfig = loadRuntimeConfig();
let syncedLecturesQueue: SyncedTelegramLecture[] = [];
let syncedPdfsQueue: SyncedTelegramPdf[] = [];
const fileHashToTelegramFileId = new Map<string, string>();

// Track the most recently uploaded media (video or pdf) so a follow-up text message auto-updates it!
let lastUploadedVideoMessageId: number | null = null;
let lastUploadedMediaType: 'video' | 'pdf' = 'video';
let lastUploadedPdfMessageId: number | null = null;

const pendingEditVideoByChat = new Map<string, number>();
const pendingRenameOnlyByChat = new Map<string, number>();
const pendingEditPdfByChat = new Map<string, number>();
const pendingRenamePdfByChat = new Map<string, number>();

// Fast in-memory cache for resolved Bot API download URLs (<20MB files)
const resolvedBotFileUrlCache = new Map<
  string,
  { url: string; size?: number; isTooBig?: boolean; expiresAt: number }
>();

// Fast in-memory cache for MTProto message media (>20MB files up to 2GB)
const mtprotoMediaCache = new Map<
  number,
  {
    media?: any;
    location?: any;
    dcId?: number;
    chatId?: string;
    size: number;
    mimeType: string;
  }
>();

// Fast RAM-only 512KB Chunk LRU Cache + Pinned Head/Tail Cache for <0.5s instant video start!
const RAM_CHUNK_CACHE_MAX =
  Number(process.env.RAM_CHUNK_CACHE_MAX) ||
  Math.max(32, Math.min(1600, Math.floor((effectiveMemBytes() * 0.06) / (512 * 1024)))); // 512 KB each (~6% of RAM; the disk cache + OS page cache hold the rest — lean build Nov 1 2026)
const ramVideoChunkCache = new Map<string, Buffer>();
const pinnedHeadTailChunks = new Map<string, Buffer>();
const inFlightChunkPromises = new Map<string, Promise<Buffer | null>>();

// Full-file RAM buffer cache for fast Bot API videos (<=25MB) for 0ms instant seeking
const RAM_FULL_VIDEO_MAX = Number(process.env.RAM_FULL_VIDEO_MAX) || (effectiveMemBytes() < 1.5 * 1024 ** 3 ? 1 : 4);
const ramFullVideoBufferCache = new Map<number, { buf: Buffer; mimeType: string }>();
const inFlightFullVideoPromises = new Map<number, Promise<Buffer | null>>();

// Track active video streaming so background channel sync never competes for MTProto bandwidth
let lastActiveStreamTimestamp = 0;

// Fast RAM cache for PDF binary buffers
const ramPdfBufferCache = new Map<number, Buffer>();
function setRamPdf(msgId: number, buf: Buffer) {
  ramPdfBufferCache.delete(msgId);
  ramPdfBufferCache.set(msgId, buf);
  while (ramPdfBufferCache.size > (effectiveMemBytes() < 1.5 * 1024 ** 3 ? 2 : 8)) {
    const k = ramPdfBufferCache.keys().next().value;
    if (k === undefined) break;
    ramPdfBufferCache.delete(k);
  }
}

function setRamFullVideo(msgId: number, buf: Buffer, mimeType = 'video/mp4') {
  if (ramFullVideoBufferCache.has(msgId)) {
    ramFullVideoBufferCache.delete(msgId);
  } else if (ramFullVideoBufferCache.size >= RAM_FULL_VIDEO_MAX) {
    const oldestKey = ramFullVideoBufferCache.keys().next().value;
    if (oldestKey !== undefined) ramFullVideoBufferCache.delete(oldestKey);
  }
  ramFullVideoBufferCache.set(msgId, { buf, mimeType });
}

const PINNED_MAX =
  Number(process.env.PINNED_CHUNKS_MAX) || Math.max(24, Math.min(300, Math.floor((effectiveMemBytes() * 0.04) / (512 * 1024)))); // bounded by RAM
function setRamChunk(key: string, buf: Buffer, isPinned = false) {
  if (isPinned) {
    pinnedHeadTailChunks.delete(key);
    pinnedHeadTailChunks.set(key, buf);
    while (pinnedHeadTailChunks.size > PINNED_MAX) {
      const k = pinnedHeadTailChunks.keys().next().value;
      if (k === undefined) break;
      pinnedHeadTailChunks.delete(k);
    }
  }
  if (ramVideoChunkCache.has(key)) {
    ramVideoChunkCache.delete(key);
  } else if (ramVideoChunkCache.size >= RAM_CHUNK_CACHE_MAX) {
    const oldestKey = ramVideoChunkCache.keys().next().value;
    if (oldestKey) ramVideoChunkCache.delete(oldestKey);
  }
  ramVideoChunkCache.set(key, buf);
}

// ===== speed + load hardening (Nov 1 2026): disk chunk cache, storage download gate, shedding =====
const ppDiskDir = dataPath('chunkcache');
const ppDisk = new DiskLru(ppDiskDir, pickDiskCap(DATA_DIR), pickDiskReserve(DATA_DIR));
setInterval(() => {
  if (ppDisk.ready) ppDisk.capBytes = pickDiskCap(DATA_DIR, ppDisk.bytes);
}, 300_000).unref?.();
setTimeout(() => {
  if (ppDisk.ready) ppDisk.capBytes = pickDiskCap(DATA_DIR, ppDisk.bytes);
}, 20_000).unref?.();
const ppTgGate = new Gate(Number(process.env.PP_TG_CONC) || 24);
function ppDiskKey(messageId: number, chatId: any, offset: number) {
  return `c${String(chatId || botState.channelId || '').replace(/[^0-9]/g, '')}_${messageId}_${offset}`;
}
const VIDEO_HEADERS_DIR = path.join(process.cwd(), '.video-headers');
const localVideoHeaderCache = new Map<string, Buffer>();

function getLocalVideoHeader(messageId: number, docId?: string): Buffer | null {
  const cacheKey = `${messageId}:${docId || ''}`;
  if (localVideoHeaderCache.has(cacheKey)) {
    return localVideoHeaderCache.get(cacheKey)!;
  }

  const candidatePaths = [
    path.join(VIDEO_HEADERS_DIR, `msg_${messageId}.hdr`),
    docId ? path.join(VIDEO_HEADERS_DIR, `doc_${docId}.hdr`) : null,
  ].filter(Boolean) as string[];

  for (const p of candidatePaths) {
    try {
      if (fs.existsSync(p)) {
        const buf = fs.readFileSync(p);
        if (buf && buf.length > 0) {
          localVideoHeaderCache.set(cacheKey, buf);
          return buf;
        }
      }
    } catch {
      // ignore
    }
  }
  return null;
}

function clearRamChunksForMessage(msgId: number) {
  const prefix = `${msgId}:`;
  for (const key of Array.from(ramVideoChunkCache.keys())) {
    if (key.startsWith(prefix)) {
      ramVideoChunkCache.delete(key);
    }
  }
  for (const key of Array.from(pinnedHeadTailChunks.keys())) {
    if (key.startsWith(prefix)) {
      pinnedHeadTailChunks.delete(key);
    }
  }
  ramFullVideoBufferCache.delete(msgId);
  mtprotoMediaCache.delete(msgId);
  ramPdfBufferCache.delete(msgId);
}

function sanitizeMetadataValue(rawVal: string, fieldName: string): string {
  let v = rawVal.trim();
  const dupRegex = new RegExp(`^.*?${fieldName}\\s*:\\s*`, 'i');
  if (dupRegex.test(v)) {
    v = v.replace(dupRegex, '').trim();
  }
  v = v.replace(/^(course|subject|topic|title|name|lecture|class|pdf|note)\s*:\s*/i, '').trim();
  return v || rawVal.trim();
}

const EMBEDDED_SEED_LECTURES: Partial<SyncedTelegramLecture>[] = []; // initial data comes from the owner, never from source


function loadSyncedLecturesFromDisk() {
  try {
    const repoSeedPath = path.join(process.cwd(), '.tg-synced-lectures.json');
    const sourcePath = fs.existsSync(SYNCED_LECTURES_CACHE_PATH)
      ? SYNCED_LECTURES_CACHE_PATH
      : fs.existsSync(repoSeedPath)
      ? repoSeedPath
      : '';
    const raw: any[] = sourcePath
      ? JSON.parse(fs.readFileSync(sourcePath, 'utf-8'))
      : EMBEDDED_SEED_LECTURES;
    if (Array.isArray(raw)) {
      for (const baseItem of raw) {
        const item = { ...baseItem };
        if (item && item.telegramMessageId) {
          item.opaqueId = makeOpaqueVideoId(item.telegramMessageId);
          item.id = item.opaqueId;
          item.courseId = sanitizeMetadataValue(item.courseId || 'SSC CGL', 'course');
          const ov = videoOverridesMap.get(item.telegramMessageId);
          if (ov) {
            if (ov.title) item.title = ov.title;
            if (ov.courseId) item.courseId = ov.courseId;
            if (ov.subjectId) item.subjectId = ov.subjectId;
            if (ov.topicId) item.topicId = ov.topicId;
          }
          syncedLecturesQueue.push(item as SyncedTelegramLecture);
          if (item.telegramFileHash && item.telegramFileId) {
            fileHashToTelegramFileId.set(item.telegramFileHash, item.telegramFileId);
          }
          lastUploadedVideoMessageId = item.telegramMessageId;
        }
      }
    }
  } catch {
    // ignore
  }
  try {
    if (fs.existsSync(SYNCED_PDFS_CACHE_PATH)) {
      const raw = JSON.parse(fs.readFileSync(SYNCED_PDFS_CACHE_PATH, 'utf-8'));
      if (Array.isArray(raw)) {
        for (const item of raw) {
          if (item && item.telegramMessageId) {
            item.opaqueId = makeOpaquePdfId(item.telegramMessageId);
            item.id = item.opaqueId;
            item.courseId = sanitizeMetadataValue(item.courseId || 'SSC CGL', 'course');
            const ov = pdfOverridesMap.get(item.telegramMessageId);
            if (ov) {
              if (ov.title) item.title = ov.title;
              if (ov.courseId) item.courseId = ov.courseId;
              if (ov.subjectId) item.subjectId = ov.subjectId;
              if (ov.topicId) item.topicId = ov.topicId;
            }
            syncedPdfsQueue.push(item);
            lastUploadedPdfMessageId = item.telegramMessageId;
          }
        }
      }
    }
  } catch {
    // ignore
  }
}

function saveSyncedLecturesToDisk() {
  try {
    fs.writeFileSync(
      SYNCED_LECTURES_CACHE_PATH,
      JSON.stringify(syncedLecturesQueue, null, 2),
      'utf-8'
    );
  } catch {
    // ignore
  }
  scheduleCloudStatePush();
}

function saveSyncedPdfsToDisk() {
  try {
    fs.writeFileSync(
      SYNCED_PDFS_CACHE_PATH,
      JSON.stringify(syncedPdfsQueue, null, 2),
      'utf-8'
    );
  } catch {
    // ignore
  }
  scheduleCloudStatePush();
}

loadSyncedLecturesFromDisk();

// Persistent MTProto Client for >20MB large videos/PDFs AND live channel deletion checks
let mtprotoClient: TelegramClientType | null = null;
let mtprotoConnectingPromise: Promise<TelegramClientType | null> | null = null;
let mtprotoGen = 0;

/** Rejects after `ms` so a hung Telegram connection can never freeze a video request forever. */
function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`timeout: ${label} after ${ms} ms`)), ms);
    p.then(
      (v) => { clearTimeout(t); resolve(v); },
      (e) => { clearTimeout(t); reject(e); }
    );
  });
}

let lastMtprotoHealAt = 0;
/**
 * Self-heal after a Telegram read timed out: forget the cached per-DC auth keys (a stale key makes
 * every GetFile hang silently) and drop the client so the next read reconnects cleanly.
 */
/** gramjs 2.26 disconnect() skips exported (other-DC) senders: _exportedSenderPromises is a Map
 * but it is read with Object.values() (always []). Left alive, an old client's DC2 sender
 * reconnects in a tight loop forever after a heal and the process grows until it is OOM-killed
 * (seen Oct 30 2026 05:46Z). Disconnect them explicitly. */
function disposeExportedSenders(client: any) {
  try {
    const m = client?._exportedSenderPromises;
    const all: any[] = [];
    const collect = (v: any, depth = 0) => {
      if (!v || depth > 3) return;
      if (typeof v.then === 'function') all.push(v);
      else if (v instanceof Map) v.forEach((x: any) => collect(x, depth + 1));
      else if (typeof v === 'object' && typeof v.disconnect === 'function') all.push(Promise.resolve(v));
      else if (typeof v === 'object') Object.values(v).forEach((x: any) => collect(x, depth + 1));
    };
    collect(m);
    for (const p of all) {
      Promise.resolve(p)
        .then((s: any) => {
          if (s && typeof s.disconnect === 'function') return s.disconnect();
        })
        .catch(() => {});
    }
    m?.clear?.();
  } catch {
    // ignore
  }
}

function healMtprotoAfterTimeout(reason: string) {
  if (Date.now() - lastMtprotoHealAt < 5000) return;
  lastMtprotoHealAt = Date.now(); ppMtHeals++;
  console.warn('[stream] MTProto heal:', reason);
  for (const k of Object.keys(inMemoryDcAuthKeys)) delete inMemoryDcAuthKeys[k];
  const old = mtprotoClient;
  mtprotoClient = null;
  mtprotoConnectingPromise = null;
  mtprotoGen++;
  if (old && isSharedUserbot(old)) { void resetSharedUserbot(); return; }
  if (old) {
    disposeExportedSenders(old);
    old.disconnect().catch(() => {});
  }
}

async function resetMtprotoClient() {
  try {
    if (mtprotoClient && isSharedUserbot(mtprotoClient)) { await resetSharedUserbot(); }
    else if (mtprotoClient) {
      disposeExportedSenders(mtprotoClient);
      await mtprotoClient.disconnect().catch(() => {});
      (mtprotoClient as any).destroy?.();
    }
  } catch {
    // ignore
  }
  mtprotoClient = null;
  inMemoryMtprotoSession = '';
  try {
    if (fs.existsSync(MTPROTO_SESSION_PATH)) fs.unlinkSync(MTPROTO_SESSION_PATH);
  } catch {
    // ignore
  }
}

let userbotStreamRetryAt = 0;
let ppMtFails = 0, ppMtLastErr = '', ppMtHeals = 0;
const ppMtSeen = new Map<string, number>();
function ppMtLog(m: string) { const t = Date.now(); if (t - (ppMtSeen.get(m) || 0) < 30_000) return; ppMtSeen.set(m, t); console.log('[mtproto] ' + m); }
const userbotStreamOn = () => Boolean(process.env.TELEGRAM_USERBOT_SESSION && process.env.TELEGRAM_API_ID && process.env.TELEGRAM_API_HASH && process.env.STREAM_VIA_USERBOT !== '0' && process.env.PP_USERBOT_DISABLE !== '1'); // hub-v17: per-node kill switch → streams fall back to the bot session
async function getMtprotoClient(): Promise<TelegramClientType | null> {
  if (!mtprotoAllowed()) { ppMtLog('skip: mtproto not allowed (PREVIEW=' + PREVIEW + ', PP_ENABLE_TELEGRAM=' + (process.env.PP_ENABLE_TELEGRAM || '') + ', PP_DOWNLOAD_NODE=' + (process.env.PP_DOWNLOAD_NODE || '') + ')'); return null; }
  if (!botState.botToken) { ppMtLog('skip: no bot token (TELEGRAM_BOT_TOKEN env empty or invalid)'); return null; }
  ppMtLog('connecting: userbotStreamOn=' + userbotStreamOn() + ', retryWaitMs=' + Math.max(0, userbotStreamRetryAt - Date.now()));
  // Big videos (100 MB to 1.8 GB): stream through the logged-in owner account (userbot), not the bot, when its session is set.
  // Set STREAM_VIA_USERBOT=0 to keep the bot. If the account cannot connect, we fall back to the bot session below.
  if (userbotStreamOn() && Date.now() >= userbotStreamRetryAt) {
    try {
      const uc = await sharedUserbotClient(process.env);
      if (uc) { mtprotoClient = uc as any; ppMtFails = 0; return uc as any; }
    } catch (e: any) {
      ppMtFails++; ppMtLastErr = String(e?.errorMessage || e?.message || e).slice(0, 120);
      userbotStreamRetryAt = Date.now() + Math.min(300_000, 15_000 * 2 ** Math.min(ppMtFails, 5)); // exponential backoff, max 5 min
      console.warn('[userbot-stream] not available, using bot session:', String(e?.errorMessage || e?.message || e).slice(0, 100));
    }
  }
  if (mtprotoClient && mtprotoClient.connected) {
    return mtprotoClient;
  }
  if (mtprotoConnectingPromise) {
    return mtprotoConnectingPromise;
  }

  const myGen = mtprotoGen;
  mtprotoConnectingPromise = (async () => {
    try {
      let savedSession = inMemoryMtprotoSession;
      if (!savedSession && fs.existsSync(MTPROTO_SESSION_PATH)) {
        savedSession = fs.readFileSync(MTPROTO_SESSION_PATH, 'utf-8').trim();
      }

      const strSession = new StringSession(savedSession || '');
      strSession.setDC(5, '91.108.56.124', 443);
      await strSession.load();

      // Multi-DC AuthKey cache (e.g. DC 2 for forwarded videos) so cold starts skip 3s RSA DH + ExportAuth!
      const dcKeyInstances = new Map<number, any>();
      const AuthKeyClass = (strSession as any).authKey?.constructor;
      if (AuthKeyClass) {
        for (const [dcStr, b64Key] of Object.entries(inMemoryDcAuthKeys)) {
          const dcNum = Number(dcStr);
          if (dcNum && b64Key) {
            try {
              const ak = new AuthKeyClass();
              await ak.setKey(Buffer.from(b64Key, 'base64'));
              dcKeyInstances.set(dcNum, ak);
            } catch {
              // ignore
            }
          }
        }
      }

      const origGetAuthKey = strSession.getAuthKey.bind(strSession);
      const origSetAuthKey = strSession.setAuthKey.bind(strSession);
      strSession.getAuthKey = (dcId?: number) => {
        if (dcId && dcId !== strSession.dcId) {
          return dcKeyInstances.get(dcId);
        }
        return origGetAuthKey(dcId);
      };
      strSession.setAuthKey = (authKey: any, dcId?: number) => {
        if (dcId && dcId !== strSession.dcId) {
          if (authKey && typeof authKey.getKey === 'function') {
            dcKeyInstances.set(dcId, authKey);
            const rawBuf = authKey.getKey();
            if (Buffer.isBuffer(rawBuf) && rawBuf.length > 0) {
              const b64 = rawBuf.toString('base64');
              inMemoryDcAuthKeys[String(dcId)] = b64; // local only on this host (not pushed)
            }
          } else {
            dcKeyInstances.delete(dcId);
            delete inMemoryDcAuthKeys[String(dcId)];
          }
          return;
        }
        return origSetAuthKey(authKey, dcId);
      };

      const client = new TelegramClient(
        strSession,
        DEFAULT_API_ID,
        DEFAULT_API_HASH,
        {
          connectionRetries: 5,
        }
      );
      (client as any)._updateLoop = async () => {};
      try { (client as any).setLogLevel('error'); } catch { /* ignore */ }

      // Reuse main sender when file lives on the Bot's own DC (DC 5) -> 0ms sender setup!
      const origGetSender = (client as any).getSender.bind(client);
      (client as any).getSender = async (dcId?: number) => {
        if (!dcId || dcId === client.session.dcId) {
          return (client as any)._sender;
        }
        return origGetSender(dcId);
      };

      const origCreateExported = (client as any)._createExportedSender.bind(client);
      (client as any)._createExportedSender = (dcId: number) => {
        // Host: let gramjs run its normal export/authorize flow (no forced '_authenticated').
        return origCreateExported(dcId);
      };

      let authorized = false;
      if (savedSession) {
        try {
          await client.connect();
          authorized = await client.isUserAuthorized();
        } catch (authErr: any) {
          const msg = String(authErr?.errorMessage || authErr?.message || '');
          if (msg.includes('AUTH_KEY_DUPLICATED') || msg.includes('406')) {
            console.warn('AUTH_KEY_DUPLICATED on connect. Regenerating clean session...');
            savedSession = '';
            inMemoryMtprotoSession = '';
            try {
              if (fs.existsSync(MTPROTO_SESSION_PATH)) fs.unlinkSync(MTPROTO_SESSION_PATH);
            } catch {
              // ignore
            }
          }
          authorized = false;
        }
      }

      if (!authorized) {
        const freshSession = new StringSession('');
        freshSession.setDC(5, '91.108.56.124', 443);
        const freshClient = new TelegramClient(
          freshSession,
          DEFAULT_API_ID,
          DEFAULT_API_HASH,
          { connectionRetries: 5 }
        );
        (freshClient as any)._updateLoop = async () => {};
        await freshClient.start({ botAuthToken: botState.botToken });
        const authenticated = await freshClient.getMe();
        if (!(authenticated as any)?.bot) { await freshClient.disconnect(); throw new Error('Configured storage reader must be a Telegram bot'); }
        mtprotoClient = freshClient;
        const newSession = freshSession.save();
        if (newSession) {
          inMemoryMtprotoSession = newSession;
          try {
            fs.writeFileSync(MTPROTO_SESSION_PATH, newSession, 'utf-8');
          } catch {
            // ignore
          }
        }
        return freshClient;
      }

      const newSession = strSession.save();
      if (newSession) {
        inMemoryMtprotoSession = newSession;
        try {
          fs.writeFileSync(MTPROTO_SESSION_PATH, newSession, 'utf-8');
        } catch {
          // ignore
        }
      }
      mtprotoClient = client;
      return client;
    } catch (err) {
      console.error('MTProto init error:', err);
      return null;
    } finally {
      if (myGen === mtprotoGen) mtprotoConnectingPromise = null;
    }
  })();

  return mtprotoConnectingPromise;
}

function formatDurationSeconds(sec?: number): string {
  if (!sec || isNaN(sec)) return '15:00';
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function parseDurationStringToSec(str: string): number {
  const parts = str.split(':').map((n) => parseInt(n, 10));
  if (parts.length === 2 && !isNaN(parts[0]) && !isNaN(parts[1])) {
    return parts[0] * 60 + parts[1];
  }
  return 900;
}

function hasExplicitMetadataFields(text: string): boolean {
  if (!text) return false;
  return (
    /(?:^|\n|\|)\s*(course|subject|topic|title|name|lecture|class|pdf|note)\s*:/i.test(text) ||
    /#(course|subject|topic):/i.test(text)
  );
}

export function parseTelegramChannelCaption(
  rawCaption: string,
  messageId: number,
  defaultDuration = '15:00'
) {
  // Strip any automated relay tag prefix like #RELAY_8d2961a1-...#
  const caption = (rawCaption || '').replace(/^#RELAY_[^#]+#\s*/i, '').trim();

  let courseId = sanitizeMetadataValue(botState.defaultCourse || 'SSC CGL', 'course');
  let subjectId = sanitizeMetadataValue(botState.defaultSubject || 'Maths (गणित)', 'subject');
  let topicId = sanitizeMetadataValue(botState.defaultTopic || 'Percentage', 'topic');
  let duration = defaultDuration;
  let pages = 10;
  let title = `Class Lecture #${messageId}`;

  const folderMatch = caption.match(/(?:📁\s*)?Folder\s*:\s*([^\n🎞📦|]+)/i);
  const extractedFolder = folderMatch ? folderMatch[1].trim() : '';

  const lower = caption.toLowerCase();
  if (!hasExplicitMetadataFields(caption)) {
    if (
      lower.includes('ssc') ||
      lower.includes('cgl') ||
      lower.includes('chsl') ||
      lower.includes('cpo')
    ) {
      courseId = 'SSC CGL';
      if (
        lower.includes('geo') ||
        lower.includes('polity') ||
        lower.includes('history') ||
        lower.includes('gk') ||
        lower.includes('general') ||
        lower.includes('current') ||
        lower.includes('affairs')
      ) {
        subjectId = 'General Awareness';
        topicId =
          extractedFolder ||
          (lower.includes('current') || lower.includes('affairs')
            ? 'Weekly Current Affairs'
            : 'General Introduction to India');
      } else if (lower.includes('english') || lower.includes('vocab')) {
        subjectId = 'English';
        topicId = extractedFolder || 'Error Spotting';
      } else if (lower.includes('reason')) {
        subjectId = 'Reasoning';
        topicId = extractedFolder || 'Analogy & Series';
      } else if (extractedFolder) {
        topicId = extractedFolder;
      }
    } else if (lower.includes('rrb') || lower.includes('railway') || lower.includes('ntpc')) {
      courseId = 'Railway RRB NTPC';
      subjectId = 'Maths (गणित)';
      topicId = extractedFolder || 'Number System';
    } else if (/\b(bank|banking|ibps|sbi\s*po|ibps\s*po)\b/i.test(caption)) {
      courseId = 'Banking IBPS PO';
      subjectId = 'Quantitative Aptitude';
      topicId = extractedFolder || 'Simplification';
    } else if (/\bnda\b/i.test(caption)) {
      courseId = 'NDA / NA';
      subjectId = 'Mathematics';
      topicId = extractedFolder || 'Sets & Relations';
    } else if (
      lower.includes('police') ||
      lower.includes('हिंदी') ||
      lower.includes('संधि')
    ) {
      courseId = 'UP Police Constable';
      subjectId = 'सामान्य हिंदी';
      topicId = extractedFolder || 'संधि';
    }
  }

  const segments = caption
    .split(/\n|\|/)
    .map((s) => s.trim())
    .filter(Boolean);

  const bodyLines: string[] = [];
  let inMarkdownSection = false;
  const markdownLines: string[] = [];
  let explicitTitle = '';

  for (const seg of segments) {
    if (seg === '---') {
      inMarkdownSection = true;
      continue;
    }
    if (!inMarkdownSection && seg.startsWith('#')) {
      const tokens = seg.split(/\s+/);
      for (const token of tokens) {
        if (token.startsWith('#course:'))
          courseId = sanitizeMetadataValue(token.replace('#course:', '').replace(/_/g, ' '), 'course');
        else if (token.startsWith('#subject:'))
          subjectId = sanitizeMetadataValue(token.replace('#subject:', '').replace(/_/g, ' '), 'subject');
        else if (token.startsWith('#topic:'))
          topicId = sanitizeMetadataValue(token.replace('#topic:', '').replace(/_/g, ' '), 'topic');
        else if (token.startsWith('#duration:'))
          duration = token.replace('#duration:', '').trim();
        else if (token.startsWith('#pages:'))
          pages = parseInt(token.replace('#pages:', ''), 10) || 10;
      }
      continue;
    }

    if (!inMarkdownSection) {
      const kvMatch = seg.match(
        /^.*?\b(course|subject|topic|title|name|lecture|class|pdf|note)\s*:\s*(.+)$/i
      );
      if (kvMatch) {
        const key = kvMatch[1].toLowerCase();
        const val = kvMatch[2].trim();
        if (key === 'course') courseId = sanitizeMetadataValue(val, 'course');
        else if (key === 'subject') subjectId = sanitizeMetadataValue(val, 'subject');
        else if (key === 'topic') topicId = sanitizeMetadataValue(val, 'topic');
        else if (
          key === 'title' ||
          key === 'name' ||
          key === 'lecture' ||
          key === 'class' ||
          key === 'pdf' ||
          key === 'note'
        )
          explicitTitle = sanitizeMetadataValue(val, key);
        continue;
      }
    }

    if (inMarkdownSection) {
      markdownLines.push(seg);
    } else {
      bodyLines.push(seg);
    }
  }

  if (explicitTitle) {
    title = explicitTitle;
  } else if (bodyLines.length > 0) {
    title = bodyLines[0];
  }

  const description = bodyLines.slice(1).join(' ') || `${title}`;
  const noteMarkdown =
    markdownLines.length > 0
      ? `# ${title}\n\n${markdownLines.join('\n')}`
      : `# ${title}\n\n${description}`;

  return {
    courseId,
    subjectId,
    topicId,
    title,
    description,
    duration,
    pages,
    noteMarkdown,
    messageId,
  };
}

/**
 * REAL-TIME CHANNEL VERIFICATION & SYNC (BOTH VIDEOS & PDFs):
 * 1. Checks if any video or PDF was deleted on Telegram -> immediately removes it!
 * 2. Discovers any new video or PDF messages in the channel and pairs follow-up metadata messages automatically!
 */
let isChannelSyncRunning = false;
let lastChannelSyncTime = 0;

async function syncChannelStateWithTelegram(force = false, extraIds: number[] = []): Promise<{
  removedCount: number;
  addedOrUpdatedCount: number;
  totalActive: number;
  totalPdfs: number;
}> {
  if (isChannelSyncRunning) {
    return {
      removedCount: 0,
      addedOrUpdatedCount: 0,
      totalActive: syncedLecturesQueue.length,
      totalPdfs: syncedPdfsQueue.length,
    };
  }
  if (
    !force &&
    (Date.now() - lastChannelSyncTime < 25000 ||
      Date.now() - lastActiveStreamTimestamp < 18000)
  ) {
    return {
      removedCount: 0,
      addedOrUpdatedCount: 0,
      totalActive: syncedLecturesQueue.length,
      totalPdfs: syncedPdfsQueue.length,
    };
  }

  isChannelSyncRunning = true;
  lastChannelSyncTime = Date.now();
  let removedCount = 0;
  let addedOrUpdatedCount = 0;

  try {
    const client = await getMtprotoClient();
    if (!client || !botState.channelId) {
      return {
        removedCount: 0,
        addedOrUpdatedCount: 0,
        totalActive: syncedLecturesQueue.length,
        totalPdfs: syncedPdfsQueue.length,
      };
    }

    const existingVidIds = syncedLecturesQueue.map((l) => l.telegramMessageId);
    const existingPdfIds = syncedPdfsQueue.map((p) => p.telegramMessageId);
    const allKnownIds = [...existingVidIds, ...existingPdfIds];
    const maxKnownId = allKnownIds.length > 0 ? Math.max(...allKnownIds, 40) : 50;
    const scanStart = Math.max(1, maxKnownId - 40);
    const scanIds = new Set<number>([...allKnownIds, ...extraIds]);
    for (let i = scanStart; i <= maxKnownId + 20; i++) {
      scanIds.add(i);
    }

    const sortedIds = Array.from(scanIds).sort((a, b) => a - b);
    const msgs = await client.getMessages(botState.channelId, { ids: sortedIds });

    const validVideoMsgMap = new Map<number, any>();
    const validPdfMsgMap = new Map<number, any>();
    const metadataMsgMap = new Map<number, { text: string; replyToMsgId?: number }>();

    for (const m of msgs) {
      if (!m || (m as any).className === 'MessageEmpty') continue;
      const doc = (m.media as any)?.document;
      let docFileName = '';
      if (doc && Array.isArray(doc.attributes)) {
        for (const attr of doc.attributes) {
          if (attr.className === 'DocumentAttributeFilename' && attr.fileName) {
            docFileName = String(attr.fileName);
          }
        }
      }

      const isVideo =
        doc &&
        (String(doc.mimeType || '').startsWith('video/') ||
          (Array.isArray(doc.attributes) &&
            doc.attributes.some((a: any) => a.className === 'DocumentAttributeVideo')));

      const isPdf =
        doc &&
        !isVideo &&
        (String(doc.mimeType || '').toLowerCase() === 'application/pdf' ||
          docFileName.toLowerCase().endsWith('.pdf'));

      if (isVideo) {
        validVideoMsgMap.set(m.id, m);
      } else if (isPdf) {
        validPdfMsgMap.set(m.id, m);
      } else if (
        m.message &&
        !String(m.message).startsWith('#PP_CLOUD_STATE_') &&
        hasExplicitMetadataFields(m.message)
      ) {
        if (!String(m.message).includes('✅') && !String(m.message).includes('🟢')) {
          metadataMsgMap.set(m.id, {
            text: m.message,
            replyToMsgId: m.replyTo?.replyToMsgId,
          });
        }
      }
    }

    // Only treat messages as deleted if MTProto actually returned valid channel messages (prevents cold-start wipe!)
    const channelRespondOk =
      validVideoMsgMap.size > 0 ||
      validPdfMsgMap.size > 0 ||
      msgs.some((m) => m && (m as any).className !== 'MessageEmpty');

    let pdfRemoved = 0;
    if (channelRespondOk) {
      // 2A. Remove any lecture whose Telegram message was explicitly deleted (MessageEmpty) from the channel!
      const beforeVidLen = syncedLecturesQueue.length;
      syncedLecturesQueue = syncedLecturesQueue.filter((lec) => {
        const stillExists = validVideoMsgMap.has(lec.telegramMessageId);
        if (!stillExists) {
          clearRamChunksForMessage(lec.telegramMessageId);
        }
        return stillExists;
      });
      removedCount += beforeVidLen - syncedLecturesQueue.length;

      // 2B. Remove any PDF whose Telegram message was deleted from the channel!
      const beforePdfLen = syncedPdfsQueue.length;
      syncedPdfsQueue = syncedPdfsQueue.filter((pdf) => {
        const stillExists = validPdfMsgMap.has(pdf.telegramMessageId);
        if (!stillExists) {
          clearRamChunksForMessage(pdf.telegramMessageId);
        }
        return stillExists;
      });
      pdfRemoved = beforePdfLen - syncedPdfsQueue.length;
      removedCount += pdfRemoved;
    }

    // 3A. Add/Update any video found in the channel
    for (const [msgId, m] of validVideoMsgMap.entries()) {
      const doc = (m.media as any).document;
      const fileSize = Number(doc.size || 0);
      let durationSec = 900;
      let fileName = '';
      if (Array.isArray(doc.attributes)) {
        for (const attr of doc.attributes) {
          if (attr.className === 'DocumentAttributeVideo' && attr.duration) {
            durationSec = Number(attr.duration);
          }
          if (attr.className === 'DocumentAttributeFilename' && attr.fileName) {
            fileName = String(attr.fileName).replace(/\.[^/.]+$/, '');
          }
        }
      }

      const docIdStr = doc.id ? String(doc.id) : '';
      const accessHashStr = doc.accessHash ? String(doc.accessHash) : '';
      const fileRefB64Str = doc.fileReference
        ? Buffer.from(doc.fileReference).toString('base64')
        : '';
      const dcIdNum = Number(doc.dcId || 5);

      const loc =
        docIdStr && accessHashStr && fileRefB64Str
          ? new Api.InputDocumentFileLocation({
              id: bigInt(docIdStr),
              accessHash: bigInt(accessHashStr),
              fileReference: Buffer.from(fileRefB64Str, 'base64'),
              thumbSize: '',
            })
          : undefined;

      mtprotoMediaCache.set(msgId, {
        media: m.media,
        location: loc,
        dcId: dcIdNum,
        chatId: botState.channelId,
        size: fileSize,
        mimeType: doc.mimeType || 'video/mp4',
      });

      const existing = syncedLecturesQueue.find((l) => l.telegramMessageId === msgId);
      const ov = videoOverridesMap.get(msgId);
      if (!existing && ppIsRemoved('v', msgId)) continue; // removed from the site in the web admin
      if (!existing) {
        const rawCaption = m.message || fileName || `Class Lecture #${msgId}`;
        const durationStr = formatDurationSeconds(durationSec);
        const parsed = parseTelegramChannelCaption(rawCaption, msgId, durationStr);
        const opaqueId = makeOpaqueVideoId(msgId);

        syncedLecturesQueue.push({
          id: opaqueId,
          opaqueId,
          courseId: ov?.courseId || parsed.courseId,
          subjectId: ov?.subjectId || parsed.subjectId,
          topicId: ov?.topicId || parsed.topicId,
          title: ov?.title || parsed.title,
          description: parsed.description,
          duration: durationStr,
          durationSeconds: durationSec,
          orderIndex: msgId,
          telegramMessageId: msgId,
          telegramChatId: botState.channelId,
          telegramFileId: '',
          telegramFileHash: `tg_live_msg_${msgId}`,
          fileSize,
          dcId: dcIdNum,
          docId: docIdStr,
          accessHash: accessHashStr,
          fileRefB64: fileRefB64Str,
          videoStreamType: 'proxy_mtproto',
          noteTitle: `${(ov?.title || parsed.title).replace(/[^a-zA-Z0-9_\-]/g, '_').slice(0, 40)}_Notes.pdf`,
          noteTelegramFileHash: `tg_note_msg_${msgId}`,
          notePageCount: 10,
          noteContentMarkdown: parsed.noteMarkdown,
          syncedAt: new Date().toISOString(),
        });
        lastUploadedVideoMessageId = msgId;
        addedOrUpdatedCount++;
      } else {
        existing.opaqueId = makeOpaqueVideoId(msgId);
        if (dcIdNum) existing.dcId = dcIdNum;
        if (docIdStr) existing.docId = docIdStr;
        if (accessHashStr) existing.accessHash = accessHashStr;
        if (fileRefB64Str) existing.fileRefB64 = fileRefB64Str;
        if (m.message && hasExplicitMetadataFields(m.message) && !ov) {
          const parsed = parseTelegramChannelCaption(m.message, msgId, existing.duration);
          if (
            existing.title !== parsed.title ||
            existing.courseId !== parsed.courseId ||
            existing.subjectId !== parsed.subjectId ||
            existing.topicId !== parsed.topicId
          ) {
            existing.courseId = parsed.courseId;
            existing.subjectId = parsed.subjectId;
            existing.topicId = parsed.topicId;
            existing.title = parsed.title;
            addedOrUpdatedCount++;
          }
        }
        if (ov) {
          if (ov.title && existing.title !== ov.title) {
            existing.title = ov.title;
            addedOrUpdatedCount++;
          }
          if (ov.courseId && existing.courseId !== ov.courseId) {
            existing.courseId = ov.courseId;
            addedOrUpdatedCount++;
          }
          if (ov.subjectId && existing.subjectId !== ov.subjectId) {
            existing.subjectId = ov.subjectId;
            addedOrUpdatedCount++;
          }
          if (ov.topicId && existing.topicId !== ov.topicId) {
            existing.topicId = ov.topicId;
            addedOrUpdatedCount++;
          }
        }
      }
    }

    // 3B. Add/Update any PDF document found in the channel
    let pdfAddedOrUpdated = 0;
    for (const [msgId, m] of validPdfMsgMap.entries()) {
      const doc = (m.media as any).document;
      const fileSize = Number(doc.size || 0);
      let fileName = '';
      if (Array.isArray(doc.attributes)) {
        for (const attr of doc.attributes) {
          if (attr.className === 'DocumentAttributeFilename' && attr.fileName) {
            fileName = String(attr.fileName).replace(/\.[^/.]+$/, '');
          }
        }
      }

      mtprotoMediaCache.set(msgId, {
        media: m.media,
        size: fileSize,
        mimeType: 'application/pdf',
      });

      const existingPdf = syncedPdfsQueue.find((p) => p.telegramMessageId === msgId);
      const ov = pdfOverridesMap.get(msgId);
      if (!existingPdf && ppIsRemoved('p', msgId)) continue; // removed from the site in the web admin
      const opaqueId = makeOpaquePdfId(msgId);

      if (!existingPdf) {
        const rawCaption = m.message || fileName || `Class Notes PDF #${msgId}`;
        const parsed = parseTelegramChannelCaption(rawCaption, msgId);
        syncedPdfsQueue.push({
          id: opaqueId,
          opaqueId,
          courseId: ov?.courseId || parsed.courseId,
          subjectId: ov?.subjectId || parsed.subjectId,
          topicId: ov?.topicId || parsed.topicId,
          title: ov?.title || parsed.title,
          orderIndex: msgId,
          telegramMessageId: msgId,
          telegramChatId: botState.channelId,
          telegramFileId: '',
          fileSize,
          syncedAt: new Date().toISOString(),
        });
        lastUploadedPdfMessageId = msgId;
        pdfAddedOrUpdated++;
        addedOrUpdatedCount++;
      } else {
        existingPdf.opaqueId = opaqueId;
        existingPdf.id = opaqueId;
        if (m.message && hasExplicitMetadataFields(m.message) && !ov) {
          const parsed = parseTelegramChannelCaption(m.message, msgId);
          if (
            existingPdf.title !== parsed.title ||
            existingPdf.courseId !== parsed.courseId ||
            existingPdf.subjectId !== parsed.subjectId ||
            existingPdf.topicId !== parsed.topicId
          ) {
            existingPdf.courseId = parsed.courseId;
            existingPdf.subjectId = parsed.subjectId;
            existingPdf.topicId = parsed.topicId;
            existingPdf.title = parsed.title;
            pdfAddedOrUpdated++;
            addedOrUpdatedCount++;
          }
        }
        if (ov) {
          if (ov.title && existingPdf.title !== ov.title) {
            existingPdf.title = ov.title;
            pdfAddedOrUpdated++;
          }
          if (ov.courseId && existingPdf.courseId !== ov.courseId) {
            existingPdf.courseId = ov.courseId;
            pdfAddedOrUpdated++;
          }
          if (ov.subjectId && existingPdf.subjectId !== ov.subjectId) {
            existingPdf.subjectId = ov.subjectId;
            pdfAddedOrUpdated++;
          }
          if (ov.topicId && existingPdf.topicId !== ov.topicId) {
            existingPdf.topicId = ov.topicId;
            pdfAddedOrUpdated++;
          }
        }
      }
    }

    // 4. Pair follow-up metadata messages with preceding Video OR PDF!
    for (const [metaMsgId, metaObj] of metadataMsgMap.entries()) {
      let targetLecture: SyncedTelegramLecture | undefined;
      let targetPdf: SyncedTelegramPdf | undefined;

      if (metaObj.replyToMsgId) {
        targetLecture = syncedLecturesQueue.find(
          (l) => l.telegramMessageId === metaObj.replyToMsgId
        );
        targetPdf = syncedPdfsQueue.find(
          (p) => p.telegramMessageId === metaObj.replyToMsgId
        );
      }

      if (!targetLecture && !targetPdf) {
        const precedingVideos = syncedLecturesQueue
          .filter(
            (l) =>
              l.telegramMessageId < metaMsgId && metaMsgId - l.telegramMessageId <= 5
          )
          .sort((a, b) => b.telegramMessageId - a.telegramMessageId);
        const precedingPdfs = syncedPdfsQueue
          .filter(
            (p) =>
              p.telegramMessageId < metaMsgId && metaMsgId - p.telegramMessageId <= 5
          )
          .sort((a, b) => b.telegramMessageId - a.telegramMessageId);

        const bestVid = precedingVideos[0];
        const bestPdf = precedingPdfs[0];
        if (bestPdf && (!bestVid || bestPdf.telegramMessageId > bestVid.telegramMessageId)) {
          targetPdf = bestPdf;
        } else {
          targetLecture = bestVid;
        }
      }

      if (targetPdf) {
        const ov = pdfOverridesMap.get(targetPdf.telegramMessageId);
        const parsed = parseTelegramChannelCaption(metaObj.text, targetPdf.telegramMessageId);
        const nextCourse = ov?.courseId || parsed.courseId;
        const nextSubject = ov?.subjectId || parsed.subjectId;
        const nextTopic = ov?.topicId || parsed.topicId;
        const nextTitle = ov?.title || parsed.title;

        if (
          targetPdf.title !== nextTitle ||
          targetPdf.courseId !== nextCourse ||
          targetPdf.subjectId !== nextSubject ||
          targetPdf.topicId !== nextTopic
        ) {
          targetPdf.courseId = nextCourse;
          targetPdf.subjectId = nextSubject;
          targetPdf.topicId = nextTopic;
          targetPdf.title = nextTitle;
          pdfAddedOrUpdated++;
          addedOrUpdatedCount++;
        }
      } else if (targetLecture) {
        const ov = videoOverridesMap.get(targetLecture.telegramMessageId);
        const parsed = parseTelegramChannelCaption(
          metaObj.text,
          targetLecture.telegramMessageId,
          targetLecture.duration
        );
        const nextCourse = ov?.courseId || parsed.courseId;
        const nextSubject = ov?.subjectId || parsed.subjectId;
        const nextTopic = ov?.topicId || parsed.topicId;
        const nextTitle = ov?.title || parsed.title;

        if (
          targetLecture.title !== nextTitle ||
          targetLecture.courseId !== nextCourse ||
          targetLecture.subjectId !== nextSubject ||
          targetLecture.topicId !== nextTopic
        ) {
          targetLecture.courseId = nextCourse;
          targetLecture.subjectId = nextSubject;
          targetLecture.topicId = nextTopic;
          targetLecture.title = nextTitle;
          targetLecture.description = parsed.description;
          addedOrUpdatedCount++;
        }
      }
    }

    syncedLecturesQueue.sort((a, b) => a.telegramMessageId - b.telegramMessageId);
    syncedPdfsQueue.sort((a, b) => a.telegramMessageId - b.telegramMessageId);

    if (removedCount > 0 || addedOrUpdatedCount > 0) {
      saveSyncedLecturesToDisk();
    }
    if (pdfRemoved > 0 || pdfAddedOrUpdated > 0) {
      saveSyncedPdfsToDisk();
    }
  } catch (err: any) {
    const errMsg = String(err?.errorMessage || err?.message || '');
    if (errMsg.includes('AUTH_KEY_DUPLICATED') || errMsg.includes('406')) {
      console.warn('AUTH_KEY_DUPLICATED in channel sync. Resetting client...');
      await resetMtprotoClient();
    } else {
      console.warn('Channel sync warning:', err);
    }
  } finally {
    isChannelSyncRunning = false;
  }

  return {
    removedCount,
    addedOrUpdatedCount,
    totalActive: syncedLecturesQueue.length,
    totalPdfs: syncedPdfsQueue.length,
  };
}

async function resolveTelegramFileUrl(fileId: string) {
  if (!fileId) return null;
  const cached = resolvedBotFileUrlCache.get(fileId);
  if (cached && cached.expiresAt > Date.now()) {
    return cached;
  }
  if (!botState.botToken) return null;

  try {
    const fileResp = await fetch(
      `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getFile?file_id=${encodeURIComponent(
        fileId
      )}`
    );
    const fileData = await fileResp.json();
    if (fileData?.ok && fileData.result?.file_path) {
      const entry = {
        url: `${TELEGRAM_LOCAL_API_ROOT}/file/bot${botState.botToken}/${fileData.result.file_path}`,
        size: fileData.result.file_size,
        isTooBig: false,
        expiresAt: Date.now() + 45 * 60 * 1000,
      };
      resolvedBotFileUrlCache.set(fileId, entry);
      return entry;
    }
    if (
      fileData?.description &&
      String(fileData.description).toLowerCase().includes('too big')
    ) {
      const entry = {
        url: '',
        isTooBig: true,
        expiresAt: Date.now() + 60 * 60 * 1000,
      };
      resolvedBotFileUrlCache.set(fileId, entry);
      return entry;
    }
  } catch {
    // ignore
  }
  return null;
}

async function resolveMtprotoMedia(
  messageId: number,
  chatId?: string,
  forceRefresh = false
) {
  if (!messageId) return null;
  if (!forceRefresh) {
    const cached = mtprotoMediaCache.get(messageId);
    if (cached) return cached;

    // Instant 0ms lookup from cached InputDocumentFileLocation (no client.getMessages needed!)
    const lec = syncedLecturesQueue.find((l) => l.telegramMessageId === messageId);
    if (
      lec &&
      lec.docId &&
      lec.accessHash &&
      lec.fileRefB64 &&
      lec.dcId &&
      lec.fileSize
    ) {
      try {
        const location = new Api.InputDocumentFileLocation({
          id: bigInt(lec.docId),
          accessHash: bigInt(lec.accessHash),
          fileReference: Buffer.from(lec.fileRefB64, 'base64'),
          thumbSize: '',
        });
        const info = {
          media: undefined,
          location,
          dcId: lec.dcId,
          chatId: chatId || lec.telegramChatId || botState.channelId,
          size: lec.fileSize,
          mimeType: 'video/mp4',
        };
        mtprotoMediaCache.set(messageId, info);
        return info;
      } catch {
        // fallback to getMessages
      }
    }
  }

  const client = await getMtprotoClient();
  if (!client) return null;

  const targetChannel = chatId || botState.channelId || '';
  if (!targetChannel) return null;
  try {
    const msgs = await client.getMessages(targetChannel, { ids: [messageId] });
    const msg = msgs?.[0];
    const doc = msg?.media && (msg.media as any).document;
    if (msg?.media && doc) {
      const docIdStr = String(doc.id);
      const accessHashStr = String(doc.accessHash);
      const fileRefB64Str = Buffer.from(doc.fileReference).toString('base64');
      const dcIdNum = Number(doc.dcId || 5);
      const location = new Api.InputDocumentFileLocation({
        id: bigInt(docIdStr),
        accessHash: bigInt(accessHashStr),
        fileReference: Buffer.from(doc.fileReference),
        thumbSize: '',
      });
      const info = {
        media: msg.media,
        location,
        dcId: dcIdNum,
        chatId: targetChannel,
        size: Number(doc.size),
        mimeType: doc.mimeType || 'video/mp4',
      };
      mtprotoMediaCache.set(messageId, info);

      // Update lecture metadata in RAM & Cloud State so future cold starts are 0ms
      const lec = syncedLecturesQueue.find((l) => l.telegramMessageId === messageId);
      if (lec) {
        const changed =
          lec.fileRefB64 !== fileRefB64Str || lec.docId !== docIdStr;
        lec.dcId = dcIdNum;
        lec.docId = docIdStr;
        lec.accessHash = accessHashStr;
        lec.fileRefB64 = fileRefB64Str;
        lec.fileSize = Number(doc.size);
        if (changed) {
          scheduleCloudStatePush();
        }
      }
      return info;
    }
  } catch (err: any) {
    const errMsg = String(err?.errorMessage || err?.message || '');
    if (errMsg.includes('AUTH_KEY_DUPLICATED') || errMsg.includes('406')) {
      console.warn(`AUTH_KEY_DUPLICATED in getMessages(${messageId}). Reconnecting fresh client...`);
      await resetMtprotoClient();
      const freshClient = await getMtprotoClient();
      if (freshClient) {
        try {
          const retryMsgs = await freshClient.getMessages(targetChannel, { ids: [messageId] });
          const msg = retryMsgs?.[0];
          const doc = msg?.media && (msg.media as any).document;
          if (msg?.media && doc) {
            const docIdStr = String(doc.id);
            const accessHashStr = String(doc.accessHash);
            const fileRefB64Str = Buffer.from(doc.fileReference).toString('base64');
            const dcIdNum = Number(doc.dcId || 5);
            const location = new Api.InputDocumentFileLocation({
              id: bigInt(docIdStr),
              accessHash: bigInt(accessHashStr),
              fileReference: Buffer.from(doc.fileReference),
              thumbSize: '',
            });
            const info = {
              media: msg.media,
              location,
              dcId: dcIdNum,
              chatId: targetChannel,
              size: Number(doc.size),
              mimeType: doc.mimeType || 'video/mp4',
            };
            mtprotoMediaCache.set(messageId, info);
            return info;
          }
        } catch {
          // ignore retry failure
        }
      }
    }
    console.error(`MTProto getMessages(${messageId}) error:`, err);
  }
  return null;
}

/**
 * Fetch a single 512KB aligned block from MTProto using direct multiplexed Api.upload.GetFile
 * (bypasses iterDownload's Semaphore(1) so 8 chunks = 4MB download in ~600ms in parallel!)
 */
const CHUNK_SIZE = 512 * 1024;
/** One chunk read with a hard time limit; on a timeout the client is healed and the read retried once. */
async function fetchMtprotoAlignedChunk(
  messageId: number,
  alignedOffset: number,
  mtMediaOrInfo: any,
  pinInRam = false,
  low = false
): Promise<Buffer | null> {
  const first = await fetchMtprotoAlignedChunkOnce(messageId, alignedOffset, mtMediaOrInfo, pinInRam, low);
  if (first) return first;
  if (low) return null;
  if (Date.now() - lastMtprotoTimeoutAt > 30000) return null; // a real error, not a hang
  healMtprotoAfterTimeout(`chunk ${messageId}:${alignedOffset}`);
  return fetchMtprotoAlignedChunkOnce(messageId, alignedOffset, mtMediaOrInfo, pinInRam);
}

let lastMtprotoTimeoutAt = 0;

async function fetchMtprotoAlignedChunkOnce(
  messageId: number,
  alignedOffset: number,
  mtMediaOrInfo: any,
  pinInRam = false,
  low = false
): Promise<Buffer | null> {
  const key = `${messageId}:${alignedOffset}`;
  const pinned = pinnedHeadTailChunks.get(key);
  if (pinned) return pinned;

  const cached = ramVideoChunkCache.get(key);
  if (cached) {
    if (pinInRam) pinnedHeadTailChunks.set(key, cached);
    return cached;
  }

  const existingPromise = inFlightChunkPromises.get(key);
  if (existingPromise) {
    if (low) return existingPromise;
    const shared = await existingPromise; // may be a background warm-up that gave up in the queue
    if (shared) return shared;
    const again = inFlightChunkPromises.get(key);
    if (again) return again;
  }

  const p = (async () => {
    const dk = ppDiskKey(messageId, mtMediaOrInfo?.chatId, alignedOffset);
    let gated = false;
    try {
      // 1) server disk cache (survives restarts; 100 viewers of one lecture = one storage download)
      const fromDisk = await ppDisk.get(dk);
      if (fromDisk) {
        if (pinInRam) ppDisk.pin(dk);
        setRamChunk(key, fromDisk, pinInRam || alignedOffset < CHUNK_SIZE * 12);
        return fromDisk;
      }
      // 2) bounded number of parallel storage downloads; player reads jump the queue
      gated = await ppTgGate.acquire(low ? 4000 : 20000, low);
      if (!gated) return null;
      const client = await withTimeout(getMtprotoClient(), 12000, 'MTProto connect');
      if (!client) return null;

      let location = mtMediaOrInfo?.location;
      let dcId = mtMediaOrInfo?.dcId;
      const rawMedia = mtMediaOrInfo?.media || mtMediaOrInfo;

      if (!location && rawMedia) {
        const info = utils.getFileInfo(rawMedia);
        location = info.location;
        dcId = info.dcId;
      }

      if (!location) {
        const refreshed = await resolveMtprotoMedia(
          messageId,
          mtMediaOrInfo?.chatId,
          true
        );
        if (!refreshed?.location) return null;
        location = refreshed.location;
        dcId = refreshed.dcId;
      }

      // Host: gramjs's own downloader (pooled exported senders per DC). The hand-rolled
      // GetFile-with-custom-sender path stalled + reconnect-stormed on DC2 here.
      const downloadOnce = async (loc: any, targetDc?: number) => {
        for await (const rawChunk of client.iterDownload({
          file: loc,
          offset: bigInt(alignedOffset),
          requestSize: CHUNK_SIZE,
          limit: 1,
          dcId: targetDc,
        } as any)) {
          return Buffer.from(rawChunk as any);
        }
        return null;
      };

      try {
        const buf = await withTimeout(downloadOnce(location, dcId), 10000, `GetFile dc${dcId}`);
        if (buf) {
          setRamChunk(key, buf, pinInRam || alignedOffset < CHUNK_SIZE * 12);
          ppDisk.put(dk, buf, pinInRam);
          return buf;
        }
      } catch (err: any) {
        const errMsg = String(err?.errorMessage || err?.message || '');
        if (
          errMsg.includes('FILE_REFERENCE_') ||
          errMsg.includes('FILEREF_') ||
          errMsg.includes('FILE_MIGRATE_')
        ) {
          const refreshed = await resolveMtprotoMedia(
            messageId,
            mtMediaOrInfo?.chatId,
            true
          );
          if (refreshed?.location) {
            const buf = await downloadOnce(refreshed.location, refreshed.dcId);
            if (buf) {
              setRamChunk(key, buf, pinInRam || alignedOffset < CHUNK_SIZE * 12);
              ppDisk.put(dk, buf, pinInRam);
              return buf;
            }
          }
        }
        throw err;
      }
      return null;
    } catch (err: any) {
      if (String(err?.message || '').startsWith('timeout:')) lastMtprotoTimeoutAt = Date.now();
      console.error(`Chunk fetch error (${key}):`, err?.message || err);
      return null;
    } finally {
      if (gated) ppTgGate.release();
      inFlightChunkPromises.delete(key);
    }
  })();

  inFlightChunkPromises.set(key, p);
  return p;
}

const prewarmedMessagesSet = new Set<number>();
async function prewarmVideoChunks(messageId: number, chatId?: string) {
  if (!messageId) return;
  const key0 = `${messageId}:0`;
  if (pinnedHeadTailChunks.has(key0) && prewarmedMessagesSet.has(messageId)) {
    return;
  }
  prewarmedMessagesSet.add(messageId);
  try {
    const mtMedia = await resolveMtprotoMedia(messageId, chatId);
    if (!mtMedia) return;
    // Pin the whole first window (moov + first keyframes, 12 x 512 KB) in RAM, in parallel,
    // so the first 206 of the player is served from memory.
    const head = await Promise.all(
      Array.from({ length: 12 }, (_, i) =>
        fetchMtprotoAlignedChunk(messageId, i * CHUNK_SIZE, mtMedia, true, true).catch(() => null)
      )
    );
    // Host addition: when the 'moov' index sits at the END (after mdat), pin the tail too
    // (max 8 MB), so the player's second request is also served from memory.
    try {
      const h0 = head[0];
      const total = Number((mtMedia as any).size || 0);
      if (h0 && total) {
        let off = 0;
        while (off + 8 <= h0.length) {
          let size = h0.readUInt32BE(off);
          const type = h0.toString('latin1', off + 4, off + 8);
          if (size === 1 && off + 16 <= h0.length) size = Number(h0.readBigUInt64BE(off + 8));
          if (size < 8 || type === 'moov') break;
          if (type === 'mdat') {
            const moovStart = off + size;
            if (moovStart < total && total - moovStart <= 8 * 1024 * 1024) {
              const tasks: Promise<any>[] = [];
              for (let a = Math.floor(moovStart / CHUNK_SIZE) * CHUNK_SIZE; a < total; a += CHUNK_SIZE) {
                tasks.push(fetchMtprotoAlignedChunk(messageId, a, mtMedia, true, true).catch(() => null));
              }
              await Promise.all(tasks);
            }
            break;
          }
          off += size;
        }
      }
    } catch {
      // ignore
    }
  } catch {
    // ignore prewarm errors
  }
}

/**
 * Download complete PDF buffer into RAM for XOR-protected Canvas streaming
 */
async function fetchPdfBufferFromTelegram(pdf: SyncedTelegramPdf): Promise<Buffer | null> {
  const cached = ramPdfBufferCache.get(pdf.telegramMessageId);
  if (cached) return cached;

  // 1. Try Bot API first if fileId is present and <= 20MB
  if (pdf.telegramFileId && (!pdf.fileSize || pdf.fileSize <= 20 * 1024 * 1024)) {
    const resolved = await resolveTelegramFileUrl(pdf.telegramFileId);
    if (resolved && !resolved.isTooBig && resolved.url) {
      try {
        const resp = await fetch(resolved.url);
        if (resp.ok) {
          const arr = await resp.arrayBuffer();
          const buf = Buffer.from(arr);
          if (buf.length <= 25 * 1024 * 1024) {
            setRamPdf(pdf.telegramMessageId, buf);
          }
          return buf;
        }
      } catch {
        // fallback to MTProto
      }
    }
  }

  // 2. Fallback / Primary via MTProto
  const mtMedia = await resolveMtprotoMedia(
    pdf.telegramMessageId,
    pdf.telegramChatId || botState.channelId
  );
  if (!mtMedia || !mtMedia.media) return null;

  try {
    const client = await getMtprotoClient();
    if (!client) return null;
    const chunks: Buffer[] = [];
    for await (const rawChunk of client.iterDownload({
      file: mtMedia.media,
      requestSize: CHUNK_SIZE,
    })) {
      chunks.push(Buffer.from(rawChunk));
    }
    const fullBuf = Buffer.concat(chunks);
    if (fullBuf.length > 0 && fullBuf.length <= 25 * 1024 * 1024) {
      setRamPdf(pdf.telegramMessageId, fullBuf);
    }
    return fullBuf;
  } catch (err) {
    console.error('MTProto PDF download error:', err);
    return null;
  }
}

/**
 * Telegram Bot API Helpers
 */
async function sendTelegramMessage(
  chatId: number | string,
  text: string,
  replyMarkup?: any,
  replyToMessageId?: number
): Promise<number | null> {
  if (!botState.botToken) return null;
  if (simCapture && String(chatId) === '1') {
    simCapture.push({ method: 'sendMessage', text, reply_markup: replyMarkup });
    return 900 + simCapture.length;
  }
  try {
    const body: any = {
      chat_id: chatId,
      text,
      parse_mode: 'HTML',
      disable_web_page_preview: true,
    };
    if (replyMarkup) body.reply_markup = replyMarkup;
    if (replyToMessageId) body.reply_to_message_id = replyToMessageId;

    const r = await fetch(
      `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/sendMessage`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      }
    );
    const d = await r.json();
    const sentId = d?.result?.message_id || null;
    if (sentId && String(chatId).startsWith('-100')) {
      botState.botReplyMessageIds = botState.botReplyMessageIds || [];
      botState.botReplyMessageIds.push(sentId);
      saveRuntimeConfig(botState);
    }
    return sentId;
  } catch (err) {
    console.error('Telegram sendMessage error:', err);
    return null;
  }
}

async function editTelegramMessage(
  chatId: number | string,
  messageId: number,
  text: string,
  replyMarkup?: any
) {
  if (!botState.botToken) return;
  if (simCapture && String(chatId) === '1') {
    simCapture.push({ method: 'editMessageText', text, reply_markup: replyMarkup });
    return;
  }
  try {
    const body: any = {
      chat_id: chatId,
      message_id: messageId,
      text,
      parse_mode: 'HTML',
      disable_web_page_preview: true,
    };
    if (replyMarkup) body.reply_markup = replyMarkup;
    await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/editMessageText`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
  } catch {
    // ignore
  }
}

async function deleteTelegramMessage(chatId: number | string, messageId: number) {
  if (!botState.botToken) return false;
  try {
    const r = await fetch(
      `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/deleteMessage`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ chat_id: chatId, message_id: messageId }),
      }
    );
    const d = await r.json();
    return Boolean(d?.ok);
  } catch {
    return false;
  }
}

async function answerCallbackQuery(callbackQueryId: string, text?: string) {
  if (!botState.botToken) return;
  if (simCapture && callbackQueryId === 'sim') {
    simCapture.push({ method: 'answerCallbackQuery', text });
    return;
  }
  try {
    await fetch(
      `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/answerCallbackQuery`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          callback_query_id: callbackQueryId,
          text,
          show_alert: false,
        }),
      }
    );
  } catch {
    // ignore
  }
}

const SITE_CONFIG_PATH = dataPath('.tg-site-config.json');

export interface SiteConfig {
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
  customCourses: Array<{ id: string; name: string; code: string; color: string; bannerUrl?: string }>;
  adminLayout?: any;
}

const DEFAULT_SITE_CONFIG: SiteConfig = {
  appName: 'Rojgar Bull',
  logoText: 'प',
  logoUrl: '',
  accentColor: '#0F6B66',
  pdfEnabled: false,
  forceJoinEnabled: false,
  forceJoinChannelUrl: '',
  forceJoinChannelName: 'Official Study Channel',
  forceJoinMessage: 'Sabhi Free Video Classes dekhne ke liye pehle hamara Official Channel join karein!',
  announcementEnabled: false,
  announcementText: '🔥 New Live Batch & Video Lectures Added! Check your course now.',
  maintenanceMode: false,
  maintenanceMessage: 'Website par abhi nayi classes update ho rahi hain. Kripya kuch der baad wapas aayein.',
  watermarkText: '',
  allowSpeedControl: true,
  customCourses: [],
};

function loadSiteConfig(): SiteConfig {
  try {
    if (fs.existsSync(SITE_CONFIG_PATH)) {
      const raw = JSON.parse(fs.readFileSync(SITE_CONFIG_PATH, 'utf-8'));
      const merged: SiteConfig = {
        ...DEFAULT_SITE_CONFIG,
        ...raw,
        pdfEnabled: typeof raw.pdfEnabledV2 === 'boolean' ? raw.pdfEnabledV2 : false,
      };
      if (merged.logoUrl && merged.logoUrl.startsWith('/api/telegram/photo/')) {
        const rawFileId = decodeURIComponent(
          merged.logoUrl.replace('/api/telegram/photo/', '')
        );
        merged.logoUrl = registerOpaqueAssetId(rawFileId);
      }
      return merged;
    }
  } catch {
    // ignore
  }
  return { ...DEFAULT_SITE_CONFIG };
}

function saveSiteConfig(cfg: SiteConfig) {
  try {
    fs.writeFileSync(
      SITE_CONFIG_PATH,
      JSON.stringify({ ...cfg, pdfEnabledV2: Boolean(cfg.pdfEnabled) }, null, 2),
      'utf-8'
    );
  } catch {
    // ignore
  }
  scheduleCloudStatePush();
}

let siteConfig: SiteConfig = loadSiteConfig();

/**
 * TELEGRAM CHANNEL PINNED CLOUD DATABASE (#PP_CLOUD_STATE_V3)
 * Keeps AI Studio, Telegram Bot, and Vercel Serverless 100% synchronized in <100ms!
 */
const CLOUD_STATE_PREFIX = '#PP_CLOUD_STATE_V3:';
let pinnedCloudMsgId: number | null = null;
let cloudPushTimer: NodeJS.Timeout | null = null;
let lastCloudPullTime = 0;
let isCloudPullInFlight: Promise<void> | null = null;

function buildCloudStatePayload(): any {
  const videoOverridesObj: Record<string, MediaOverride> = {};
  for (const [k, v] of videoOverridesMap.entries()) {
    videoOverridesObj[String(k)] = v;
  }
  const pdfOverridesObj: Record<string, MediaOverride> = {};
  for (const [k, v] of pdfOverridesMap.entries()) {
    pdfOverridesObj[String(k)] = v;
  }
  const bannersObj: Record<string, string> = {};
  for (const [k, v] of courseBannersMap.entries()) {
    bannersObj[k] = v;
  }

  // Keep payload compact so 100+ lectures fit easily in a single 4096-char pinned message
  const compactLectures = syncedLecturesQueue.map((l) => ({
    m: l.telegramMessageId,
    c: l.courseId,
    s: l.subjectId,
    tp: l.topicId,
    t: l.title,
    d: l.duration,
    ds: l.durationSeconds,
    f: l.telegramFileId || '',
    sz: l.fileSize || 0,
    ch: l.telegramChatId || botState.channelId,
    dc: l.dcId || 5,
    di: l.docId || '',
    ah: l.accessHash || '',
    fr: l.fileRefB64 || '',
  }));

  const compactPdfs = syncedPdfsQueue.map((p) => ({
    m: p.telegramMessageId,
    c: p.courseId,
    s: p.subjectId,
    tp: p.topicId,
    t: p.title,
    f: p.telegramFileId || '',
    sz: p.fileSize || 0,
    ch: p.telegramChatId || botState.channelId,
  }));

  let currentSession = inMemoryMtprotoSession;
  if (!currentSession && fs.existsSync(MTPROTO_SESSION_PATH)) {
    try {
      currentSession = fs.readFileSync(MTPROTO_SESSION_PATH, 'utf-8').trim();
      inMemoryMtprotoSession = currentSession;
    } catch {
      // ignore
    }
  }

  const payload = {
    v: 3,
    ts: Date.now(),
    L: compactLectures,
    P: compactPdfs,
    S: siteConfig,
    VO: videoOverridesObj,
    PO: pdfOverridesObj,
    B: bannersObj,
    DC: botState.defaultCourse,
    DS: botState.defaultSubject,
    DT: botState.defaultTopic,
    DK: cloudDkPassthrough,
  };
  return payload;
}
function buildCloudStateSnapshotString(): string {
  const compressed = zlib.deflateSync(Buffer.from(JSON.stringify(buildCloudStatePayload()), 'utf-8'));
  return `${CLOUD_STATE_PREFIX}${compressed.toString('base64')}`;
}

let cloudDkPassthrough: Record<string, string> = {};
function applyCloudStateSnapshotString(text: string): boolean {
  if (!text || !text.startsWith(CLOUD_STATE_PREFIX)) return false;
  try {
    const b64 = text.slice(CLOUD_STATE_PREFIX.length).trim();
    const rawJson = zlib.inflateSync(Buffer.from(b64, 'base64')).toString('utf-8');
    return applyCloudStateObject(JSON.parse(rawJson));
  } catch (err) {
    console.warn('Cloud state parse warning:', err);
    return false;
  }
}
function applyCloudStateObject(data: any): boolean {
  try {
    if (!data || data.v !== 3) return false;

    // Host isolation: the pinned DC auth keys belong to the Vercel deploy's session. This host
    // keeps its own keys in memory and passes the pinned ones through untouched (sharing them
    // caused a reconnect storm + out-of-memory restart on 2026-10-30).
    if (data.DK && typeof data.DK === 'object') {
      cloudDkPassthrough = data.DK;
    }

    if (data.VO && typeof data.VO === 'object') {
      videoOverridesMap.clear();
      for (const [k, v] of Object.entries(data.VO)) {
        videoOverridesMap.set(Number(k), v as MediaOverride);
      }
    }
    if (data.PO && typeof data.PO === 'object') {
      pdfOverridesMap.clear();
      for (const [k, v] of Object.entries(data.PO)) {
        pdfOverridesMap.set(Number(k), v as MediaOverride);
      }
    }
    if (data.B && typeof data.B === 'object') {
      courseBannersMap.clear();
      for (const [k, v] of Object.entries(data.B)) {
        if (typeof v === 'string' && v) {
          courseBannersMap.set(k, v);
        }
      }
    }
    if (data.S && typeof data.S === 'object') {
      siteConfig = {
        ...DEFAULT_SITE_CONFIG,
        ...data.S,
        pdfEnabled: Boolean(data.S.pdfEnabled),
      };
    }
    if (data.DC) botState.defaultCourse = String(data.DC);
    if (data.DS) botState.defaultSubject = String(data.DS);
    if (data.DT) botState.defaultTopic = String(data.DT);

    if (Array.isArray(data.L)) {
      syncedLecturesQueue = data.L.map((item: any) => {
        const msgId = Number(item.m);
        const opaqueId = makeOpaqueVideoId(msgId);
        const fileHash = `tg_live_msg_${msgId}`;
        if (item.f) {
          fileHashToTelegramFileId.set(fileHash, String(item.f));
        }
        return {
          id: opaqueId,
          opaqueId,
          courseId: String(item.c || 'SSC CGL'),
          subjectId: String(item.s || 'Maths (गणित)'),
          topicId: String(item.tp || 'Percentage'),
          title: String(item.t || `Class Lecture #${msgId}`),
          description: String(item.t || ''),
          duration: String(item.d || '15:00'),
          durationSeconds: Number(item.ds || 900),
          orderIndex: msgId,
          telegramMessageId: msgId,
          telegramChatId: String(item.ch || botState.channelId),
          telegramFileId: String(item.f || ''),
          telegramFileHash: fileHash,
          fileSize: Number(item.sz || 0),
          dcId: Number(item.dc || 5),
          docId: item.di ? String(item.di) : undefined,
          accessHash: item.ah ? String(item.ah) : undefined,
          fileRefB64: item.fr ? String(item.fr) : undefined,
          videoStreamType:
            Number(item.sz || 0) > 20 * 1024 * 1024 || !item.f
              ? 'proxy_mtproto'
              : 'proxy_botapi',
          noteTitle: `${String(item.t || 'Lecture').replace(/[^a-zA-Z0-9_\-]/g, '_').slice(0, 40)}_Notes.pdf`,
          noteTelegramFileHash: `tg_note_msg_${msgId}`,
          notePageCount: 10,
          noteContentMarkdown: `# ${item.t || 'Lecture'}`,
          syncedAt: new Date().toISOString(),
        } as SyncedTelegramLecture;
      });
    }

    if (Array.isArray(data.P)) {
      syncedPdfsQueue = data.P.map((item: any) => {
        const msgId = Number(item.m);
        const opaqueId = makeOpaquePdfId(msgId);
        return {
          id: opaqueId,
          opaqueId,
          courseId: String(item.c || 'SSC CGL'),
          subjectId: String(item.s || 'Maths (गणित)'),
          topicId: String(item.tp || 'Percentage'),
          title: String(item.t || `Class Notes PDF #${msgId}`),
          orderIndex: msgId,
          telegramMessageId: msgId,
          telegramChatId: String(item.ch || botState.channelId),
          telegramFileId: String(item.f || ''),
          fileSize: Number(item.sz || 0),
          syncedAt: new Date().toISOString(),
        } as SyncedTelegramPdf;
      });
    }

    return true;
  } catch (err) {
    console.warn('Cloud state parse warning:', err);
    return false;
  }
}

let cloudPulledOnce = false; // never push before the pinned state was read once
async function pushCloudStateToTelegram(): Promise<void> {
  if (!botState.botToken || !botState.channelId) return;
  if (!cloudPulledOnce) return;
  if (cloudPushInFlight) {
    cloudPushAgain = true;
    return cloudPushInFlight;
  }
  cloudPushInFlight = (async () => {
    try {
      do {
        cloudPushAgain = false;
        await pushCloudStateOnce();
      } while (cloudPushAgain);
    } finally {
      cloudPushInFlight = null;
    }
  })();
  return cloudPushInFlight;
}

/* Cloud state v4 (Tab, Nov 1 2026): a pinned text message holds at most 4096 chars, and 17 videos
 * already used 3,979. When the snapshot no longer fits, the full state is uploaded as a small
 * document in the storage channel and the pinned text becomes a pointer
 * (#PP_CLOUD_STATE_V3: + deflate({v:4, ts, doc, fid})). Older code reads v!==3 as "no state" and never
 * pushes over it. Unchanged state is not re-pushed (hash check), so the channel is not spammed. */
let cloudPushInFlight: Promise<void> | null = null;
let cloudPushAgain = false;
let lastPushedBodyHash = '';
let lastPushedTs = 0;
let lastAppliedCloudTs = 0;
let stateDocMsgId: number | null = null;
// Where this host's state message lives (kept on disk too: Aarav may pin his own posts in the channel,
// and getChat only shows the newest pin).
const CLOUD_PTR_PATH = dataPath('cloud-state-ptr.json');
try {
  const ptr = JSON.parse(fs.readFileSync(CLOUD_PTR_PATH, 'utf-8'));
  if (ptr && ptr.pin) pinnedCloudMsgId = Number(ptr.pin);
  if (ptr && ptr.doc) stateDocMsgId = Number(ptr.doc);
  if (ptr && ptr.ts) lastAppliedCloudTs = Number(ptr.ts);
} catch {
  // no pointer yet
}
function saveCloudPtr(extra: any = {}) {
  try {
    fs.writeFileSync(CLOUD_PTR_PATH, JSON.stringify({ pin: pinnedCloudMsgId, doc: stateDocMsgId, ts: lastPushedTs || lastAppliedCloudTs, ...extra }));
  } catch {
    // ignore
  }
}
const ppCloudInfo: { at: string; ok: boolean; mode: string; chars: number; err: string } = { at: '', ok: false, mode: '', chars: 0, err: '' };
function ppLastCloudSaveInfo() {
  return { ...ppCloudInfo };
}
async function ppFlushCloud(): Promise<void> {
  if (cloudPushTimer) {
    clearTimeout(cloudPushTimer);
    cloudPushTimer = null;
  }
  try {
    await pushCloudStateToTelegram();
  } catch {
    // reported in ppCloudInfo
  }
}

async function pushCloudStateOnce(): Promise<void> {
  try {
    const payload = buildCloudStatePayload();
    // file references (fr) refresh on every channel re-scan; they are cache hints, not state —
    // leave them out of the change check (still saved whenever something real changes, or every 6 h)
    const stable = { ...payload, ts: 0, DK: 0, L: (payload.L || []).map((l: any) => ({ ...l, fr: '' })) };
    const bodyHash = crypto.createHash('sha256').update(JSON.stringify(stable)).digest('hex');
    if (bodyHash === lastPushedBodyHash && Date.now() - lastPushedTs < 6 * 3600 * 1000) return;
    const deflated = zlib.deflateSync(Buffer.from(JSON.stringify(payload), 'utf-8'));
    let snapshotText = `${CLOUD_STATE_PREFIX}${deflated.toString('base64')}`;
    let mode = 'text';
    let newDocId: number | null = null;
    if (snapshotText.length > 4000) {
      mode = 'doc';
      const form = new FormData();
      form.append('chat_id', String(botState.channelId));
      form.append('disable_notification', 'true');
      form.append('document', new Blob([deflated], { type: 'application/octet-stream' }), `pp_cloud_state_${payload.ts}.bin`);
      const upRes = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/sendDocument`, { method: 'POST', body: form as any });
      const upData: any = await upRes.json();
      const fid = upData?.result?.document?.file_id;
      newDocId = Number(upData?.result?.message_id || 0) || null;
      if (!upData?.ok || !fid || !newDocId) throw new Error('state doc upload failed: ' + String(upData?.description || upRes.status));
      const ptr = zlib.deflateSync(Buffer.from(JSON.stringify({ v: 4, ts: payload.ts, doc: newDocId, fid }), 'utf-8'));
      snapshotText = `${CLOUD_STATE_PREFIX}${ptr.toString('base64')}`;
    }

    // 1. Discover existing pinned cloud state message if we don't have its ID yet
    if (!pinnedCloudMsgId) {
      const chatRes = await fetch(
        `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getChat?chat_id=${encodeURIComponent(botState.channelId)}`
      );
      const chatData = await chatRes.json();
      const pinned = chatData?.result?.pinned_message;
      if (pinned?.message_id && String(pinned.text || '').startsWith(CLOUD_STATE_PREFIX)) {
        pinnedCloudMsgId = Number(pinned.message_id);
      }
    }
    let saved = false;
    // 2. Edit existing pinned cloud state message if present
    if (pinnedCloudMsgId) {
      const editRes = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/editMessageText`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ chat_id: botState.channelId, message_id: pinnedCloudMsgId, text: snapshotText, disable_web_page_preview: true }),
      });
      const editData = await editRes.json();
      if (editData?.ok || String(editData?.description || '').includes('message is not modified')) saved = true;
      else ppCloudInfo.err = 'pin edit: ' + String(editData?.description || editRes.status).slice(0, 120);
    }
    // 3. Otherwise create and pin a new cloud state message silently
    if (!saved) {
      const sendRes = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/sendMessage`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ chat_id: botState.channelId, text: snapshotText, disable_notification: true, disable_web_page_preview: true }),
      });
      const sendData = await sendRes.json();
      const newMsgId = sendData?.result?.message_id;
      if (newMsgId) {
        pinnedCloudMsgId = Number(newMsgId);
        saved = true; // the pointer file finds it; pin only when the owner has no pin of his own on top
        try {
          const chk: any = await (await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getChat?chat_id=${encodeURIComponent(botState.channelId)}`)).json();
          const top = chk?.result?.pinned_message;
          if (!top || String(top.text || '').startsWith(CLOUD_STATE_PREFIX)) {
            await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/pinChatMessage`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ chat_id: botState.channelId, message_id: pinnedCloudMsgId, disable_notification: true }),
            });
          }
        } catch {
          // ignore
        }
      } else {
        ppCloudInfo.err = 'send: ' + String(sendData?.description || sendRes.status).slice(0, 120);
      }
    }
    if (saved) {
      lastPushedBodyHash = bodyHash;
      lastPushedTs = payload.ts;
      lastAppliedCloudTs = payload.ts;
      const oldDoc = stateDocMsgId;
      if (mode === 'doc') stateDocMsgId = newDocId;
      if (oldDoc && oldDoc !== stateDocMsgId) deleteTelegramMessage(botState.channelId, oldDoc).catch(() => {});
      if (mode === 'text' && oldDoc) stateDocMsgId = null;
      saveCloudPtr();
      Object.assign(ppCloudInfo, { at: new Date().toISOString(), ok: true, mode, chars: snapshotText.length, err: '' });
    } else {
      if (newDocId) deleteTelegramMessage(botState.channelId, newDocId).catch(() => {});
      Object.assign(ppCloudInfo, { at: new Date().toISOString(), ok: false, mode });
    }
  } catch (err: any) {
    Object.assign(ppCloudInfo, { at: new Date().toISOString(), ok: false, err: String(err?.message || err).slice(0, 160) });
    console.warn('Cloud state push warning:', err);
  }
}

function scheduleCloudStatePush() {
  if (cloudPushTimer) clearTimeout(cloudPushTimer);
  cloudPushTimer = setTimeout(() => {
    cloudPushTimer = null;
    pushCloudStateToTelegram().catch(() => {});
  }, 400);
}

async function pullPinnedCloudStateFast(): Promise<boolean> {
  if (!botState.botToken || !botState.channelId) return false;
  try {
    const chatRes = await fetch(
      `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getChat?chat_id=${encodeURIComponent(
        botState.channelId
      )}`
    );
    const chatData = await chatRes.json();
    const pinned = chatData?.result?.pinned_message;
    if (chatData?.ok) {
      if (pinned?.message_id && String(pinned.text || '').startsWith(CLOUD_STATE_PREFIX)) {
        let data: any = null;
        try {
          const b64 = String(pinned.text).slice(CLOUD_STATE_PREFIX.length).trim();
          data = JSON.parse(zlib.inflateSync(Buffer.from(b64, 'base64')).toString('utf-8'));
        } catch {
          return false;
        }
        const ts = Number(data?.ts || 0);
        const floor = Math.max(lastAppliedCloudTs, lastPushedTs);
        // This host is the writer: never let an older/own copy overwrite newer local changes.
        if (cloudPushTimer || cloudPushInFlight || (floor && ts <= floor)) {
          if (Number(pinned.message_id) === pinnedCloudMsgId && data?.v === 4 && data.doc) stateDocMsgId = Number(data.doc);
          if (!pinnedCloudMsgId) pinnedCloudMsgId = Number(pinned.message_id);
          cloudPulledOnce = true;
          return true;
        }
        pinnedCloudMsgId = Number(pinned.message_id);
        if (data?.v === 4) {
          stateDocMsgId = Number(data.doc) || null;
          const fr = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getFile?file_id=${encodeURIComponent(data.fid)}`);
          const fj: any = await fr.json();
          const fpath = fj?.result?.file_path;
          if (!fpath) return false;
          const dl = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/file/bot${botState.botToken}/${fpath}`);
          if (!dl.ok) return false;
          const buf = Buffer.from(await dl.arrayBuffer());
          const inner = JSON.parse(zlib.inflateSync(buf).toString('utf-8'));
          if (cloudPushTimer || cloudPushInFlight) {
            cloudPulledOnce = true;
            return true;
          }
          const okApply = applyCloudStateObject(inner);
          if (okApply) {
            cloudPulledOnce = true;
            lastAppliedCloudTs = ts;
            lastPushedBodyHash = '';
            saveCloudPtr();
          }
          return okApply;
        }
        const okApply = applyCloudStateObject(data);
        if (okApply) {
          cloudPulledOnce = true;
          lastAppliedCloudTs = ts;
          lastPushedBodyHash = '';
          saveCloudPtr();
        }
        return okApply;
      }
      // channel readable and no state on top (none yet, or the owner pinned his own post above it):
      // this host's local files are the state; pushing (to the known message, or a new unpinned one) is safe
      cloudPulledOnce = true;
      if (pinnedCloudMsgId) return true;
    }
  } catch {
    // ignore
  }
  return false;
}

async function ensureCloudStateReady(force = false): Promise<void> {
  if (!botState.botToken || !botState.channelId) return;
  const now = Date.now();
  if (!force && lastCloudPullTime > 0 && syncedLecturesQueue.length > 0 && now - lastCloudPullTime < 4000) {
    return;
  }
  if (isCloudPullInFlight) {
    return isCloudPullInFlight;
  }

  isCloudPullInFlight = (async () => {
    lastCloudPullTime = Date.now();
    try {
      // 1. Fast ~100ms HTTPS Bot API getChat to read Pinned Cloud State (#PP_CLOUD_STATE_V3)
      const restoredFromPin = await pullPinnedCloudStateFast();

      // 2. If running on Vercel Serverless, also process any pending Bot updates (timeout=0)
      if (process.env.VERCEL) {
        try {
          const updRes = await fetch(
            `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getUpdates?offset=${pollingOffset}&timeout=0&allowed_updates=${encodeURIComponent(
              JSON.stringify([
                'message',
                'channel_post',
                'edited_channel_post',
                'callback_query',
                'my_chat_member',
              ])
            )}`
          );
          const updData = await updRes.json();
          if (!updData?.ok) {
            // 409 = a webhook is set or another server (e.g. the AI Studio preview) is polling this same bot token
            console.warn('[getUpdates] not ok:', updData?.error_code, updData?.description);
          }
          if (updData?.ok && Array.isArray(updData.result) && updData.result.length > 0) {
            for (const upd of updData.result) {
              pollingOffset = Math.max(pollingOffset, upd.update_id + 1);
              await handleTelegramUpdate(upd);
            }
            // Acknowledge processed updates on Telegram
            await fetch(
              `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getUpdates?offset=${pollingOffset}&timeout=0`
            );
            await pushCloudStateToTelegram();
          }
        } catch {
          // ignore if webhook or another instance is polling
        }
      }

      // 3. Scan the Telegram channel directly: on first load, when the queue is empty, AND every 30 s,
      //    so new channel uploads appear even when no bot update reached this serverless instance.
      if (
        !restoredFromPin ||
        syncedLecturesQueue.length === 0 ||
        Date.now() - lastChannelSyncTime > 30000
      ) {
        await syncChannelStateWithTelegram(true);
        if (syncedLecturesQueue.length > 0) {
          await pushCloudStateToTelegram();
        }
      }
    } catch (err) {
      console.warn('ensureCloudStateReady warning:', err);
    } finally {
      isCloudPullInFlight = null;
    }
  })();

  return isCloudPullInFlight;
}

const pendingBotSettingByChat = new Map<string, string>();

/**
 * Build the Interactive Super-Admin Dashboard Menu for Telegram Bot
 */
function buildAdminPanelMessage() {
  const coursesMap = new Map<string, number>();
  for (const l of syncedLecturesQueue) {
    coursesMap.set(l.courseId, (coursesMap.get(l.courseId) || 0) + 1);
  }
  for (const p of syncedPdfsQueue) {
    coursesMap.set(p.courseId, (coursesMap.get(p.courseId) || 0) + 1);
  }

  const text = [
    `<b>👑 ${siteConfig.appName.toUpperCase()} — SUPREME BOT &amp; WEB CONTROLLER</b>`,
    ``,
    `• <b>🌐 Website Name:</b> <code>${siteConfig.appName}</code> (Logo: <code>${siteConfig.logoUrl ? 'Custom Image' : siteConfig.logoText}</code>)`,
    `• <b>📄 Web PDF Notes Button:</b> <b>${siteConfig.pdfEnabled ? '🟢 ON (Visible on Web)' : '⚪ OFF (Hidden)'}</b>`,
    `• <b>🔒 Force Channel Join Gate:</b> <b>${siteConfig.forceJoinEnabled ? '🟢 ON (Active)' : '⚪ OFF'}</b>`,
    `• <b>📢 Top Announcement Bar:</b> <b>${siteConfig.announcementEnabled ? '🟢 ON' : '⚪ OFF'}</b>`,
    `• <b>🛠️ Maintenance Lock:</b> <b>${siteConfig.maintenanceMode ? '🔴 LOCKED' : '🟢 LIVE'}</b>`,
    `• <b>🎬 Live Videos:</b> <code>${syncedLecturesQueue.length}</code> | <b>📄 Live PDFs:</b> <code>${syncedPdfsQueue.length}</code>`,
    ``,
    `<b>🎯 Auto-Upload Target:</b> <code>${botState.defaultCourse} › ${botState.defaultSubject} › ${botState.defaultTopic}</code>`,
    ``,
    `<i>💡 Tip: Video ki tarah hi koi bhi <b>.PDF file</b> bhejein — vo non-downloadable Web PDF Viewer me open hogi!</i>`,
  ].join('\n');

  const keyboard = {
    inline_keyboard: [
      [
        { text: `🎬 Videos (${syncedLecturesQueue.length})`, callback_data: 'cb:videos:0' },
        { text: `📄 PDFs (${syncedPdfsQueue.length})`, callback_data: 'cb:pdfs:0' },
        { text: `📚 Courses (${coursesMap.size})`, callback_data: 'cb:courses' },
      ],
      [{ text: `➕ Add Channel (as Course)`, callback_data: 'cb:ach' }],
      [
        {
          text: siteConfig.pdfEnabled
            ? `📄 PDF Button: ON (Tap to OFF)`
            : `📄 PDF Button: OFF (Tap to ON)`,
          callback_data: 'cb:toggle_pdf',
        },
      ],
      [
        {
          text: siteConfig.forceJoinEnabled
            ? `🔒 Force Join: ON (Tap to OFF)`
            : `🔓 Force Join: OFF (Tap to ON)`,
          callback_data: 'cb:toggle_forcejoin',
        },
        { text: `🔗 Set Force Join Link`, callback_data: 'cb:set_forcejoin_url' },
      ],
      [
        { text: `🏷️ Change Web Name`, callback_data: 'cb:set_webname' },
        { text: `🎨 Change Web Logo`, callback_data: 'cb:set_weblogo' },
      ],
      [
        {
          text: siteConfig.announcementEnabled
            ? `📢 Notice Bar: ON`
            : `📢 Notice Bar: OFF`,
          callback_data: 'cb:toggle_notice',
        },
        { text: `✏️ Edit Notice Text`, callback_data: 'cb:set_notice_text' },
      ],
      [
        {
          text: siteConfig.maintenanceMode
            ? `🔴 Maintenance: ON (Unlock)`
            : `🟢 Website Live (Lock)`,
          callback_data: 'cb:toggle_maint',
        },
        { text: `🛡️ Set Player Watermark`, callback_data: 'cb:set_watermark' },
      ],
      [
        { text: `🔄 Sync Channel`, callback_data: 'cb:sync' },
        { text: `🧹 Clean Bot Replies`, callback_data: 'cb:clean_channel' },
      ],
      [
        { text: `➕ Add New Course`, callback_data: 'cb:add_course' },
        { text: `🗑️ Delete All Media`, callback_data: 'cb:clear_confirm' },
      ],
    ],
  };

  return { text, keyboard };
}

function buildVideoControlCard(lec: SyncedTelegramLecture) {
  const sizeMb = lec.fileSize
    ? `${(lec.fileSize / 1048576).toFixed(1)} MB`
    : 'Direct Stream';
  const text = [
    `<b>🎬 Video Lecture Control Card</b>`,
    ``,
    `• <b>Title:</b> <b>${lec.title}</b>`,
    `• <b>Course:</b> <code>${lec.courseId}</code>`,
    `• <b>Subject:</b> <code>${lec.subjectId}</code>`,
    `• <b>Topic:</b> <code>${lec.topicId}</code>`,
    `• <b>Duration:</b> <code>${lec.duration}</code> (${sizeMb})`,
    `• <b>Msg ID:</b> <code>#${lec.telegramMessageId}</code>`,
  ].join('\n');

  const keyboard = {
    inline_keyboard: [
      [
        {
          text: `✏️ Quick Rename Title`,
          callback_data: `cb:rename:${lec.telegramMessageId}`,
        },
        {
          text: `📂 Edit Course/Topic/Title`,
          callback_data: `cb:edit:${lec.telegramMessageId}`,
        },
      ],
      [
        {
          text: `🗑️ Delete Video (Web + TG)`,
          callback_data: `cb:del:${lec.telegramMessageId}`,
        },
      ],
      [
        { text: `⬅️ All Videos`, callback_data: 'cb:videos:0' },
        { text: `👑 Main Admin Panel`, callback_data: 'cb:panel' },
      ],
    ],
  };

  return { text, keyboard };
}

function buildPdfControlCard(pdf: SyncedTelegramPdf) {
  const sizeMb = pdf.fileSize
    ? `${(pdf.fileSize / 1048576).toFixed(2)} MB`
    : 'Protected PDF';
  const text = [
    `<b>📄 Protected PDF Control Card</b>`,
    ``,
    `• <b>Title:</b> <b>${pdf.title}</b>`,
    `• <b>Course:</b> <code>${pdf.courseId}</code>`,
    `• <b>Subject:</b> <code>${pdf.subjectId}</code>`,
    `• <b>Topic:</b> <code>${pdf.topicId}</code>`,
    `• <b>Size:</b> <code>${sizeMb}</code> (No-Download Web Canvas Mode)`,
    `• <b>Msg ID:</b> <code>#${pdf.telegramMessageId}</code>`,
  ].join('\n');

  const keyboard = {
    inline_keyboard: [
      [
        {
          text: `✏️ Quick Rename PDF`,
          callback_data: `cb:renamepdf:${pdf.telegramMessageId}`,
        },
        {
          text: `📂 Edit Course/Topic/Title`,
          callback_data: `cb:editpdf:${pdf.telegramMessageId}`,
        },
      ],
      [
        {
          text: `🗑️ Delete PDF (Web + TG)`,
          callback_data: `cb:delpdf:${pdf.telegramMessageId}`,
        },
      ],
      [
        { text: `⬅️ All PDFs`, callback_data: 'cb:pdfs:0' },
        { text: `👑 Main Admin Panel`, callback_data: 'cb:panel' },
      ],
    ],
  };

  return { text, keyboard };
}

/**
 * STRICT OWNER / CHANNEL ADMIN VERIFICATION
 * Prevents any unauthorized user from accessing the Bot Admin Panel or spoofing Webhook updates!
 */
let cachedChannelAdminIds = new Set<number>();
let lastAdminFetchTime = 0;

function getConfiguredOwnerIds(): Set<number> {
  const raw = [process.env.TELEGRAM_OWNER_ID,process.env.TELEGRAM_ADMIN_IDS].filter(Boolean).join(',');
  return new Set(raw.split(/[\s,]+/).filter(x=>/^\d{1,16}$/.test(x)).map(Number).filter(n=>Number.isSafeInteger(n)&&n>0));
}

async function refreshChannelAdminsIfNeeded(): Promise<void> {
  if (process.env.TELEGRAM_OWNER_ONLY === '1') return;
  if (!botState.botToken || !botState.channelId) return;
  if (Date.now() - lastAdminFetchTime < 10 * 60 * 1000) return;
  lastAdminFetchTime = Date.now();
  try {
    const res = await fetch(
      `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getChatAdministrators?chat_id=${encodeURIComponent(
        botState.channelId
      )}`
    );
    const data = await res.json();
    if (data?.ok && Array.isArray(data.result)) {
      for (const adm of data.result) {
        if (adm?.user?.id && !adm.user.is_bot) {
          cachedChannelAdminIds.add(Number(adm.user.id));
        }
      }
    }
  } catch {
    // ignore
  }
}

async function isAuthorizedBotAdmin(
  userId?: number,
  chatId?: number | string
): Promise<boolean> {
  // 1. Direct posts inside the configured Private Storage Channel are always authorized
  if (chatId && String(chatId) === String(botState.channelId)) {
    return true;
  }
  if (!userId) return false;

  const allowed = getConfiguredOwnerIds();
  if (allowed.has(Number(userId))) {
    return true;
  }

  // Refresh channel admins once in case a new admin was added to the private channel
  await refreshChannelAdminsIfNeeded();
  return getConfiguredOwnerIds().has(Number(userId));
}

function getWebhookSecretToken(): string {
  if (process.env.TELEGRAM_WEBHOOK_SECRET) {
    return process.env.TELEGRAM_WEBHOOK_SECRET.trim();
  }
  return crypto
    .createHmac('sha256', STREAM_HMAC_SECRET)
    .update(`pp_webhook_${botState.channelId}`)
    .digest('hex')
    .slice(0, 32);
}

/**
 * Handle Inline Button Clicks (`callback_query`) inside Telegram Bot
 */
async function handleTelegramCallbackQuery(cbq: any) {
  const cbId = cbq.id;
  const data = String(cbq.data || '');
  const chatId = cbq.message?.chat?.id;
  const messageId = cbq.message?.message_id;
  const fromUserId = cbq.from?.id;
  if (!chatId || !messageId) return;

  // STRICT OWNER / ADMIN CHECK
  if (!(await isAuthorizedBotAdmin(fromUserId, chatId))) {
    await answerCallbackQuery(cbId, '⛔ Access Denied: Authorized Owner/Admin Only!');
    return;
  }

  if (data === 'cb:ach') {
    await answerCallbackQuery(cbId, 'Add Channel');
    await showAddChannelScreen(chatId, messageId);
    return;
  }
  if (data.startsWith('cb:achp:')) {
    await answerCallbackQuery(cbId, 'Checking channel...');
    await addChannelCheck(chatId, { kind: 'id', val: data.slice('cb:achp:'.length) }, messageId);
    return;
  }
  if (data.startsWith('cb:achn:')) {
    await answerCallbackQuery(cbId, 'Creating course...');
    const cid = data.slice('cb:achn:'.length);
    const pac = pendingAddChannelByChat.get(String(chatId));
    const nm = pac && pac.id === cid ? pac.title || '' : '';
    await createCourseFromChannel(chatId, cid, nm || (seenChannels[cid]?.title ?? ''), messageId);
    return;
  }
  if (data === 'cb:achx') {
    await answerCallbackQuery(cbId, 'OK, ignored');
    await editTelegramMessage(chatId, messageId, '🚫 Theek hai, ye channel course nahi banaya. Baad me /admin → ➕ Add Channel se jod sakte ho.', {
      inline_keyboard: [[{ text: '👑 Admin Panel', callback_data: 'cb:panel' }]],
    });
    return;
  }

  if (data === 'cb:panel') {
    pendingAddChannelByChat.delete(String(chatId));
    pendingBotSettingByChat.delete(String(chatId));
    pendingEditVideoByChat.delete(String(chatId));
    pendingRenameOnlyByChat.delete(String(chatId));
    pendingEditPdfByChat.delete(String(chatId));
    pendingRenamePdfByChat.delete(String(chatId));
    await answerCallbackQuery(cbId, 'Opening Supreme Admin Panel...');
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  // --- TOGGLE PDF BUTTON ON/OFF ---
  if (data === 'cb:toggle_pdf') {
    siteConfig.pdfEnabled = !siteConfig.pdfEnabled;
    saveSiteConfig(siteConfig);
    await answerCallbackQuery(
      cbId,
      `Web PDF Button is now ${siteConfig.pdfEnabled ? 'ON (Visible)' : 'OFF (Hidden)'}!`
    );
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  // --- WEBSITE POWERS: FORCE JOIN, NAME, LOGO, NOTICE, MAINTENANCE, WATERMARK ---
  if (data === 'cb:toggle_forcejoin') {
    siteConfig.forceJoinEnabled = !siteConfig.forceJoinEnabled;
    saveSiteConfig(siteConfig);
    await answerCallbackQuery(
      cbId,
      `Force Channel Join Gate is now ${siteConfig.forceJoinEnabled ? 'ON' : 'OFF'}!`
    );
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  if (data === 'cb:set_forcejoin_url') {
    pendingBotSettingByChat.set(String(chatId), 'forceJoinUrl');
    await answerCallbackQuery(cbId, 'Send your Channel Invite Link now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>🔗 Set Force Join Channel Link</b>`,
        ``,
        `Current Link: <code>${siteConfig.forceJoinChannelUrl}</code>`,
        ``,
        `Ab agle message me apna <b>Channel Link</b> (jaise <code>https://t.me/+xxxx</code>) bhej dein:`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:panel' }]] }
    );
    return;
  }

  if (data === 'cb:set_webname') {
    pendingBotSettingByChat.set(String(chatId), 'appName');
    await answerCallbackQuery(cbId, 'Send new Website Name now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>🏷️ Change Website Name</b>`,
        ``,
        `Current Name: <b>${siteConfig.appName}</b>`,
        ``,
        `Ab agle message me apni Website ka <b>Naya Naam</b> likh kar bhejein (jaise: <code>Rojgar Path</code> ya <code>Target Academy</code>):`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:panel' }]] }
    );
    return;
  }

  if (data === 'cb:set_weblogo') {
    pendingBotSettingByChat.set(String(chatId), 'logo');
    await answerCallbackQuery(cbId, 'Send Photo or Logo Letter now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>🎨 Change Website Logo</b>`,
        ``,
        `Aap 2 tarike se Logo badal sakte hain:`,
        `1️⃣ Ya to sidha koi <b>Photo / Image</b> yahan bhej dein (vo turant Website Logo ban jayegi!)`,
        `2️⃣ Ya fir 1-2 akshar ka text bhej dein (jaise <code>प</code>, <code>RP</code>, <code>🎓</code>) ya Image URL bhej dein!`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:panel' }]] }
    );
    return;
  }

  if (data === 'cb:toggle_notice') {
    siteConfig.announcementEnabled = !siteConfig.announcementEnabled;
    saveSiteConfig(siteConfig);
    await answerCallbackQuery(
      cbId,
      `Top Announcement Bar is now ${siteConfig.announcementEnabled ? 'ON' : 'OFF'}!`
    );
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  if (data === 'cb:set_notice_text') {
    pendingBotSettingByChat.set(String(chatId), 'announcementText');
    await answerCallbackQuery(cbId, 'Send new Notice text now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>📢 Set Top Announcement / Breaking Notice</b>`,
        ``,
        `Current Notice: <i>${siteConfig.announcementText}</i>`,
        ``,
        `Ab agle message me naya Announcement text likh kar bhejein:`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:panel' }]] }
    );
    return;
  }

  if (data === 'cb:toggle_maint') {
    siteConfig.maintenanceMode = !siteConfig.maintenanceMode;
    saveSiteConfig(siteConfig);
    await answerCallbackQuery(
      cbId,
      siteConfig.maintenanceMode
        ? '🔴 Website Locked in Maintenance Mode!'
        : '🟢 Website Unlocked & Live!'
    );
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  if (data === 'cb:set_watermark') {
    pendingBotSettingByChat.set(String(chatId), 'watermarkText');
    await answerCallbackQuery(cbId, 'Send Player Watermark text!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>🛡️ Set Video &amp; PDF Security Watermark</b>`,
        ``,
        `Current Watermark: <code>${siteConfig.watermarkText || 'None'}</code>`,
        ``,
        `Video player aur PDF viewer ke upar dikhne ke liye apna Watermark text bhejein (hatane ke liye <code>off</code> likhein):`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:panel' }]] }
    );
    return;
  }

  if (data === 'cb:add_course') {
    pendingBotSettingByChat.set(String(chatId), 'addCourse');
    await answerCallbackQuery(cbId, 'Send new Course Name!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>➕ Add New Course to Home Page</b>`,
        ``,
        `Ab agle message me naye Course ka naam bhejein (jaise <code>Delhi Police 2026</code> ya <code>SSC GD Special</code>):`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:panel' }]] }
    );
    return;
  }

  if (data.startsWith('cb:banner:')) {
    const courseName = data.replace('cb:banner:', '');
    pendingBotSettingByChat.set(String(chatId), `banner:${courseName}`);
    await answerCallbackQuery(cbId, `Send Banner Photo for ${courseName}!`);
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>🖼️ Set 3D Course Banner for: ${courseName}</b>`,
        ``,
        `Ab yahan koi bhi <b>Photo / Banner Image</b> send karein (ya Image URL bhejein) — vo turant Home Page par <b>${courseName}</b> ke card par lag jayegi!`,
      ].join('\n'),
      { inline_keyboard: [[{ text: '⬅️ Cancel', callback_data: 'cb:courses' }]] }
    );
    return;
  }

  if (data === 'cb:sync') {
    await answerCallbackQuery(cbId, 'Syncing Channel Videos & PDFs...');
    const res = await syncChannelStateWithTelegram(true);
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>✅ Channel Sync Complete!</b> (Videos: ${res.totalActive} | PDFs: ${res.totalPdfs} | Removed: ${res.removedCount})\n\n` +
        text,
      keyboard
    );
    return;
  }

  // --- MANAGE VIDEOS ---
  if (data.startsWith('cb:videos:')) {
    await answerCallbackQuery(cbId);
    await syncChannelStateWithTelegram();
    const page = parseInt(data.split(':')[2] || '0', 10) || 0;
    const pageSize = 8;
    const total = syncedLecturesQueue.length;
    const slice = syncedLecturesQueue.slice(page * pageSize, (page + 1) * pageSize);

    if (total === 0) {
      await editTelegramMessage(
        chatId,
        messageId,
        `<b>📭 Website par abhi koi video nahi hai.</b>\n\nChannel me ya yahan koi bhi Video send karein!`,
        {
          inline_keyboard: [[{ text: '⬅️ Back to Admin Panel', callback_data: 'cb:panel' }]],
        }
      );
      return;
    }

    const rows: any[][] = slice.map((l) => [
      {
        text: `🎬 #${l.telegramMessageId} ${l.title.slice(0, 22)} (${l.courseId})`,
        callback_data: `cb:vid:${l.telegramMessageId}`,
      },
      {
        text: `✏️ Rename`,
        callback_data: `cb:rename:${l.telegramMessageId}`,
      },
      {
        text: `🗑️`,
        callback_data: `cb:del:${l.telegramMessageId}`,
      },
    ]);

    const navRow: any[] = [];
    if (page > 0) {
      navRow.push({ text: '⬅️ Prev', callback_data: `cb:videos:${page - 1}` });
    }
    if ((page + 1) * pageSize < total) {
      navRow.push({ text: 'Next ➡️', callback_data: `cb:videos:${page + 1}` });
    }
    if (navRow.length > 0) rows.push(navRow);
    rows.push([{ text: '👑 Back to Main Admin Panel', callback_data: 'cb:panel' }]);

    await editTelegramMessage(
      chatId,
      messageId,
      `<b>🎬 All Live Videos (${total})</b>\nKisi bhi video ka naam badalne ke liye <b>✏️ Rename</b> dabayein:`,
      { inline_keyboard: rows }
    );
    return;
  }

  if (data.startsWith('cb:vid:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const lec = syncedLecturesQueue.find((l) => l.telegramMessageId === targetMsgId);
    if (!lec) {
      await answerCallbackQuery(cbId, 'Video not found or already deleted.');
      return;
    }
    await answerCallbackQuery(cbId);
    const { text, keyboard } = buildVideoControlCard(lec);
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  if (data.startsWith('cb:rename:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const lec = syncedLecturesQueue.find((l) => l.telegramMessageId === targetMsgId);
    if (!lec) {
      await answerCallbackQuery(cbId, 'Video not found.');
      return;
    }
    pendingRenameOnlyByChat.set(String(chatId), targetMsgId);
    lastUploadedVideoMessageId = targetMsgId;
    lastUploadedMediaType = 'video';
    await answerCallbackQuery(cbId, 'Send new video title now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>✏️ Quick Rename Video #${targetMsgId}</b>`,
        ``,
        `Current Title: <code>${lec.title}</code>`,
        ``,
        `Ab agle message me <b>sirf Naya Naam (Title)</b> likh kar bhej dein — turant badal jayega!`,
      ].join('\n'),
      {
        inline_keyboard: [
          [{ text: '⬅️ Cancel', callback_data: `cb:vid:${targetMsgId}` }],
        ],
      }
    );
    return;
  }

  if (data.startsWith('cb:del:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const lec = syncedLecturesQueue.find((l) => l.telegramMessageId === targetMsgId);
    syncedLecturesQueue = syncedLecturesQueue.filter(
      (l) => l.telegramMessageId !== targetMsgId
    );
    videoOverridesMap.delete(targetMsgId);
    saveVideoOverrides();
    clearRamChunksForMessage(targetMsgId);
    saveSyncedLecturesToDisk();

    if (botState.channelId) {
      await deleteTelegramMessage(botState.channelId, targetMsgId);
    }
    if (lec?.telegramChatId && lec.telegramChatId !== botState.channelId) {
      await deleteTelegramMessage(lec.telegramChatId, targetMsgId);
    }

    await answerCallbackQuery(cbId, '🗑️ Video Deleted from Website & Telegram!');
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>🗑️ Video #${targetMsgId} (${lec?.title || ''}) Deleted Successfully!</b>\n\n` +
        text,
      keyboard
    );
    return;
  }

  if (data.startsWith('cb:edit:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const lec = syncedLecturesQueue.find((l) => l.telegramMessageId === targetMsgId);
    if (!lec) {
      await answerCallbackQuery(cbId, 'Video not found.');
      return;
    }
    pendingEditVideoByChat.set(String(chatId), targetMsgId);
    lastUploadedVideoMessageId = targetMsgId;
    lastUploadedMediaType = 'video';
    await answerCallbackQuery(cbId, 'Send new Course/Subject/Topic/Title now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>📂 Editing Video #${targetMsgId}: ${lec.title}</b>`,
        ``,
        `Ab niche diye format ko copy karke <b>sidha agla message bhej dein</b>:`,
        ``,
        `<pre>Course: ${lec.courseId}\nSubject: ${lec.subjectId}\nTopic: ${lec.topicId}\nTitle: ${lec.title}</pre>`,
      ].join('\n'),
      {
        inline_keyboard: [
          [{ text: '⬅️ Cancel & Back', callback_data: `cb:vid:${targetMsgId}` }],
        ],
      }
    );
    return;
  }

  // --- MANAGE PDFs ---
  if (data.startsWith('cb:pdfs:')) {
    await answerCallbackQuery(cbId);
    await syncChannelStateWithTelegram();
    const page = parseInt(data.split(':')[2] || '0', 10) || 0;
    const pageSize = 8;
    const total = syncedPdfsQueue.length;
    const slice = syncedPdfsQueue.slice(page * pageSize, (page + 1) * pageSize);

    if (total === 0) {
      await editTelegramMessage(
        chatId,
        messageId,
        `<b>📭 Website par abhi koi PDF Notes nahi hai.</b>\n\nChannel me ya is Bot me koi bhi <b>.PDF file</b> send karein (video ki tarah hi)!`,
        {
          inline_keyboard: [[{ text: '⬅️ Back to Admin Panel', callback_data: 'cb:panel' }]],
        }
      );
      return;
    }

    const rows: any[][] = slice.map((p) => [
      {
        text: `📄 #${p.telegramMessageId} ${p.title.slice(0, 22)} (${p.courseId})`,
        callback_data: `cb:pdf:${p.telegramMessageId}`,
      },
      {
        text: `✏️ Rename`,
        callback_data: `cb:renamepdf:${p.telegramMessageId}`,
      },
      {
        text: `🗑️`,
        callback_data: `cb:delpdf:${p.telegramMessageId}`,
      },
    ]);

    const navRow: any[] = [];
    if (page > 0) {
      navRow.push({ text: '⬅️ Prev', callback_data: `cb:pdfs:${page - 1}` });
    }
    if ((page + 1) * pageSize < total) {
      navRow.push({ text: 'Next ➡️', callback_data: `cb:pdfs:${page + 1}` });
    }
    if (navRow.length > 0) rows.push(navRow);
    rows.push([{ text: '👑 Back to Main Admin Panel', callback_data: 'cb:panel' }]);

    await editTelegramMessage(
      chatId,
      messageId,
      `<b>📄 All Live Protected PDFs (${total})</b>\n• Status: <b>${siteConfig.pdfEnabled ? '🟢 Shown on Website' : '⚪ Hidden on Website'}</b>\nKisi bhi PDF ka naam badalne ke liye <b>✏️ Rename</b> dabayein:`,
      { inline_keyboard: rows }
    );
    return;
  }

  if (data.startsWith('cb:pdf:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const pdf = syncedPdfsQueue.find((p) => p.telegramMessageId === targetMsgId);
    if (!pdf) {
      await answerCallbackQuery(cbId, 'PDF not found or already deleted.');
      return;
    }
    await answerCallbackQuery(cbId);
    const { text, keyboard } = buildPdfControlCard(pdf);
    await editTelegramMessage(chatId, messageId, text, keyboard);
    return;
  }

  if (data.startsWith('cb:renamepdf:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const pdf = syncedPdfsQueue.find((p) => p.telegramMessageId === targetMsgId);
    if (!pdf) {
      await answerCallbackQuery(cbId, 'PDF not found.');
      return;
    }
    pendingRenamePdfByChat.set(String(chatId), targetMsgId);
    lastUploadedPdfMessageId = targetMsgId;
    lastUploadedMediaType = 'pdf';
    await answerCallbackQuery(cbId, 'Send new PDF title now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>✏️ Quick Rename PDF #${targetMsgId}</b>`,
        ``,
        `Current Title: <code>${pdf.title}</code>`,
        ``,
        `Ab agle message me <b>sirf Naya PDF Naam (Title)</b> likh kar bhej dein — turant badal jayega!`,
      ].join('\n'),
      {
        inline_keyboard: [
          [{ text: '⬅️ Cancel', callback_data: `cb:pdf:${targetMsgId}` }],
        ],
      }
    );
    return;
  }

  if (data.startsWith('cb:editpdf:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const pdf = syncedPdfsQueue.find((p) => p.telegramMessageId === targetMsgId);
    if (!pdf) {
      await answerCallbackQuery(cbId, 'PDF not found.');
      return;
    }
    pendingEditPdfByChat.set(String(chatId), targetMsgId);
    lastUploadedPdfMessageId = targetMsgId;
    lastUploadedMediaType = 'pdf';
    await answerCallbackQuery(cbId, 'Send new Course/Subject/Topic/Title now!');
    await editTelegramMessage(
      chatId,
      messageId,
      [
        `<b>📂 Editing PDF #${targetMsgId}: ${pdf.title}</b>`,
        ``,
        `Ab niche diye format ko copy karke <b>sidha agla message bhej dein</b>:`,
        ``,
        `<pre>Course: ${pdf.courseId}\nSubject: ${pdf.subjectId}\nTopic: ${pdf.topicId}\nTitle: ${pdf.title}</pre>`,
      ].join('\n'),
      {
        inline_keyboard: [
          [{ text: '⬅️ Cancel & Back', callback_data: `cb:pdf:${targetMsgId}` }],
        ],
      }
    );
    return;
  }

  if (data.startsWith('cb:delpdf:')) {
    const targetMsgId = parseInt(data.split(':')[2] || '0', 10);
    const pdf = syncedPdfsQueue.find((p) => p.telegramMessageId === targetMsgId);
    syncedPdfsQueue = syncedPdfsQueue.filter((p) => p.telegramMessageId !== targetMsgId);
    pdfOverridesMap.delete(targetMsgId);
    savePdfOverrides();
    clearRamChunksForMessage(targetMsgId);
    saveSyncedPdfsToDisk();

    if (botState.channelId) {
      await deleteTelegramMessage(botState.channelId, targetMsgId);
    }
    if (pdf?.telegramChatId && pdf.telegramChatId !== botState.channelId) {
      await deleteTelegramMessage(pdf.telegramChatId, targetMsgId);
    }

    await answerCallbackQuery(cbId, '🗑️ PDF Deleted from Website & Telegram!');
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>🗑️ PDF #${targetMsgId} (${pdf?.title || ''}) Deleted Successfully!</b>\n\n` +
        text,
      keyboard
    );
    return;
  }

  // --- MANAGE COURSES ---
  if (data === 'cb:courses') {
    await answerCallbackQuery(cbId);
    const defaultNames = [
      'SSC CGL',
      'Railway RRB NTPC',
      'Banking IBPS PO',
      'NDA / NA',
      'UP Police Constable',
      ...siteConfig.customCourses.map((c) => c.name),
    ];
    const courseCounts = new Map<string, number>();
    for (const dn of defaultNames) courseCounts.set(dn, 0);
    for (const l of syncedLecturesQueue) {
      courseCounts.set(l.courseId, (courseCounts.get(l.courseId) || 0) + 1);
    }
    for (const p of syncedPdfsQueue) {
      courseCounts.set(p.courseId, (courseCounts.get(p.courseId) || 0) + 1);
    }

    const entries = Array.from(courseCounts.entries());
    const rows: any[][] = entries.map(([cName, count]) => [
      {
        text: `📚 ${cName.slice(0, 18)} (${count})`,
        callback_data: `cb:setc:${cName.slice(0, 22)}`,
      },
      {
        text: `🖼️ Banner`,
        callback_data: `cb:banner:${cName.slice(0, 22)}`,
      },
      {
        text: `🗑️`,
        callback_data: `cb:delc:${cName.slice(0, 22)}`,
      },
    ]);
    rows.push([
      { text: '➕ Add Channel', callback_data: 'cb:ach' },
      { text: '➕ Add New Course', callback_data: 'cb:add_course' },
    ]);
    rows.push([{ text: '👑 Back to Main Admin Panel', callback_data: 'cb:panel' }]);

    await editTelegramMessage(
      chatId,
      messageId,
      `<b>📚 Manage Courses &amp; 3D Banners (${entries.length})</b>\n• <b>🖼️ Banner</b> par click karke kisi bhi Course par Photo Banner lagayein\n• Course naam par click karke use Default Target banayein:`,
      { inline_keyboard: rows }
    );
    return;
  }

  if (data.startsWith('cb:setc:')) {
    const cName = data.replace('cb:setc:', '');
    botState.defaultCourse = cName;
    saveRuntimeConfig(botState);
    await answerCallbackQuery(cbId, `Default Course set to ${cName}!`);
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>🎯 Default Upload Course Set to "${cName}"!</b>\n\n` + text,
      keyboard
    );
    return;
  }

  if (data.startsWith('cb:delc:')) {
    const cPrefix = data.replace('cb:delc:', '');
    const toDeleteVids = syncedLecturesQueue.filter((l) =>
      l.courseId.startsWith(cPrefix)
    );
    for (const item of toDeleteVids) {
      clearRamChunksForMessage(item.telegramMessageId);
      videoOverridesMap.delete(item.telegramMessageId);
      if (botState.channelId) {
        await deleteTelegramMessage(botState.channelId, item.telegramMessageId);
      }
    }
    const toDeletePdfs = syncedPdfsQueue.filter((p) =>
      p.courseId.startsWith(cPrefix)
    );
    for (const item of toDeletePdfs) {
      clearRamChunksForMessage(item.telegramMessageId);
      pdfOverridesMap.delete(item.telegramMessageId);
      if (botState.channelId) {
        await deleteTelegramMessage(botState.channelId, item.telegramMessageId);
      }
    }
    saveVideoOverrides();
    savePdfOverrides();
    syncedLecturesQueue = syncedLecturesQueue.filter(
      (l) => !l.courseId.startsWith(cPrefix)
    );
    syncedPdfsQueue = syncedPdfsQueue.filter(
      (p) => !p.courseId.startsWith(cPrefix)
    );
    siteConfig.customCourses = siteConfig.customCourses.filter(
      (c) => !c.name.startsWith(cPrefix)
    );
    for (const [lid, lc] of Object.entries(linkStore.channels)) {
      if (lc.course.startsWith(cPrefix)) delete linkStore.channels[lid]; // course gone → its channel stops feeding it
    }
    saveLinkStore();
    saveSiteConfig(siteConfig);
    saveSyncedLecturesToDisk();
    saveSyncedPdfsToDisk();
    await answerCallbackQuery(cbId, `Deleted course ${cPrefix}!`);
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>🗑️ Course "${cPrefix}" deleted!</b>\n\n` + text,
      keyboard
    );
    return;
  }

  if (data === 'cb:clean_channel') {
    await answerCallbackQuery(cbId, 'Cleaning bot messages in channel...');
    let cleaned = 0;
    const ids = [
      ...(botState.botReplyMessageIds || []),
      9, 10, 11, 12, 13, 19, 20, 21, 22, 23, 25, 27, 29, 32, 35, 39, 41,
    ];
    for (const mid of ids) {
      const ok = await deleteTelegramMessage(botState.channelId, mid);
      if (ok) cleaned++;
    }
    botState.botReplyMessageIds = [];
    saveRuntimeConfig(botState);
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>🧹 Cleaned ${cleaned} bot reply messages from channel!</b>\n\n` + text,
      keyboard
    );
    return;
  }

  if (data === 'cb:clear_confirm') {
    await answerCallbackQuery(cbId);
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>⚠️ Kya aap sach me Website se SARE Videos aur PDFs hatana chahte hain?</b>`,
      {
        inline_keyboard: [
          [
            { text: '✅ Haan, Sab Delete Karo', callback_data: 'cb:clear_all' },
            { text: '❌ Cancel', callback_data: 'cb:panel' },
          ],
        ],
      }
    );
    return;
  }

  if (data === 'cb:clear_all') {
    for (const l of syncedLecturesQueue) {
      clearRamChunksForMessage(l.telegramMessageId);
      if (botState.channelId) {
        await deleteTelegramMessage(botState.channelId, l.telegramMessageId);
      }
    }
    for (const p of syncedPdfsQueue) {
      clearRamChunksForMessage(p.telegramMessageId);
      if (botState.channelId) {
        await deleteTelegramMessage(botState.channelId, p.telegramMessageId);
      }
    }
    syncedLecturesQueue = [];
    syncedPdfsQueue = [];
    videoOverridesMap.clear();
    pdfOverridesMap.clear();
    saveVideoOverrides();
    savePdfOverrides();
    saveSyncedLecturesToDisk();
    saveSyncedPdfsToDisk();
    await answerCallbackQuery(cbId, 'All media cleared!');
    const { text, keyboard } = buildAdminPanelMessage();
    await editTelegramMessage(
      chatId,
      messageId,
      `<b>✅ Sare Videos aur PDFs Website aur Channel se hata diye gaye hain!</b>\n\n` +
        text,
      keyboard
    );
    return;
  }
}

function applyVideoRenameAndOverride(
  targetLecture: SyncedTelegramLecture,
  updates: { title?: string; courseId?: string; subjectId?: string; topicId?: string }
) {
  const msgId = targetLecture.telegramMessageId;
  const existingOv = videoOverridesMap.get(msgId) || {};
  const nextOv: MediaOverride = {
    ...existingOv,
    ...(updates.title ? { title: updates.title } : {}),
    ...(updates.courseId ? { courseId: sanitizeMetadataValue(updates.courseId, 'course') } : {}),
    ...(updates.subjectId ? { subjectId: sanitizeMetadataValue(updates.subjectId, 'subject') } : {}),
    ...(updates.topicId ? { topicId: sanitizeMetadataValue(updates.topicId, 'topic') } : {}),
  };
  videoOverridesMap.set(msgId, nextOv);
  saveVideoOverrides();

  if (nextOv.title) targetLecture.title = nextOv.title;
  if (nextOv.courseId) targetLecture.courseId = nextOv.courseId;
  if (nextOv.subjectId) targetLecture.subjectId = nextOv.subjectId;
  if (nextOv.topicId) targetLecture.topicId = nextOv.topicId;
  saveSyncedLecturesToDisk();
}

function applyPdfRenameAndOverride(
  targetPdf: SyncedTelegramPdf,
  updates: { title?: string; courseId?: string; subjectId?: string; topicId?: string }
) {
  const msgId = targetPdf.telegramMessageId;
  const existingOv = pdfOverridesMap.get(msgId) || {};
  const nextOv: MediaOverride = {
    ...existingOv,
    ...(updates.title ? { title: updates.title } : {}),
    ...(updates.courseId ? { courseId: sanitizeMetadataValue(updates.courseId, 'course') } : {}),
    ...(updates.subjectId ? { subjectId: sanitizeMetadataValue(updates.subjectId, 'subject') } : {}),
    ...(updates.topicId ? { topicId: sanitizeMetadataValue(updates.topicId, 'topic') } : {}),
  };
  pdfOverridesMap.set(msgId, nextOv);
  savePdfOverrides();

  if (nextOv.title) targetPdf.title = nextOv.title;
  if (nextOv.courseId) targetPdf.courseId = nextOv.courseId;
  if (nextOv.subjectId) targetPdf.subjectId = nextOv.subjectId;
  if (nextOv.topicId) targetPdf.topicId = nextOv.topicId;
  saveSyncedPdfsToDisk();
}


/* ===================== ➕ ADD CHANNEL AS COURSE (Tab, Nov 1 2026) =====================
 * This server keeps ONE storage channel (botState.channelId); everything on the site lives there.
 * A "linked" channel is any other channel where the bot is admin: its videos/PDFs are COPIED into the
 * storage channel (Bot API copyMessages, server-side, no size limit) and placed under the chosen course.
 * New posts in a linked channel are copied the same way the moment they arrive. Owner-only. */
const LINKED_PATH = dataPath('linked-channels.json');
const SEEN_CH_PATH = dataPath('seen-channels.json');
type LinkedChannel = { id: string; title: string; course: string; addedAt: string; imported: number };
type LinkStore = { channels: Record<string, LinkedChannel>; copies: Record<string, number> };
function loadJsonFile<T>(p: string, dflt: T): T {
  try {
    return JSON.parse(fs.readFileSync(p, 'utf-8')) as T;
  } catch {
    return dflt;
  }
}
function saveJsonFile(p: string, obj: any) {
  try {
    const tmp = p + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(obj), 'utf-8');
    fs.renameSync(tmp, p);
  } catch (e) {
    console.warn('[addchan] save failed', p, e);
  }
}
const linkStore: LinkStore = loadJsonFile<LinkStore>(LINKED_PATH, { channels: {}, copies: {} });
linkStore.channels = linkStore.channels || {};
linkStore.copies = linkStore.copies || {};
const seenChannels: Record<string, { title: string; status: string; at: string; by?: number }> = loadJsonFile(SEEN_CH_PATH, {});
const saveLinkStore = () => saveJsonFile(LINKED_PATH, linkStore);
const saveSeenChannels = () => saveJsonFile(SEEN_CH_PATH, seenChannels);
const pendingAddChannelByChat = new Map<string, { step: 'ref' | 'name'; id?: string; title?: string; at: number }>();
let simCapture: any[] | null = null; // setup-key test hook: capture Telegram sends to chat 1 + owner DMs
let addChanTestOpts: { allowStorage?: boolean; onlyIds?: number[] } = {};
const ADD_SUBJECT = 'General';
const ADD_TOPIC = 'Videos';

function htmlEsc(s: any): string {
  return String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}
function primaryOwnerId(): string {
  return Array.from(getConfiguredOwnerIds())[0]?.toString() || ''; 
}
function botUsername(): string {
  return botState.botUsername || 'TeleStreamwork_bot';
}
function toFullChannelId(x: any): string {
  const s = String(x ?? '').trim().replace(/\s+/g, '');
  if (/^-100\d{5,}$/.test(s)) return s;
  const m = s.match(/^-?(\d{5,})$/);
  return m ? '-100' + m[1] : s;
}
async function tgApi(method: string, body: any): Promise<any> {
  if (simCapture && !/^(getChat|getChatMember|getMe|copyMessages|copyMessage|deleteMessage)$/.test(method)) {
    simCapture.push({ method, ...body });
    return { ok: true, result: { message_id: 900 + simCapture.length } };
  }
  try {
    const r = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/${method}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    return await r.json();
  } catch (e: any) {
    return { ok: false, description: String(e?.message || e) };
  }
}
async function dmOwner(text: string, keyboard?: any) {
  if (simCapture) {
    simCapture.push({ method: 'ownerDM', text, reply_markup: keyboard });
    return;
  }
  await sendTelegramMessage(primaryOwnerId(), text, keyboard);
}
function noteSeenChannel(chat: any, status?: string, by?: number) {
  if (!chat || chat.type !== 'channel') return;
  const id = toFullChannelId(chat.id);
  const prev = seenChannels[id] || ({} as any);
  seenChannels[id] = {
    title: String(chat.title || prev.title || id),
    status: status || prev.status || 'post',
    at: new Date().toISOString(),
    ...(by ? { by } : prev.by ? { by: prev.by } : {}),
  };
  saveSeenChannels();
}
function courseNameTaken(name: string): boolean {
  const n = name.trim().toLowerCase();
  return (
    siteConfig.customCourses.some((c) => c.name.trim().toLowerCase() === n) ||
    syncedLecturesQueue.some((l) => l.courseId.trim().toLowerCase() === n)
  );
}

/** Parse what the owner sent: forwarded post / -100 id / t.me/c/<id>/.. / @username / t.me/username. */
function parseChannelRef(msg: any, text: string): { kind: 'id' | 'user' | 'err'; val: string } {
  const fo = msg?.forward_origin || {};
  const fwd = fo.type === 'channel' ? fo.chat : msg?.forward_from_chat;
  if (fwd) {
    if (fwd.type && fwd.type !== 'channel') return { kind: 'err', val: '❌ यह पोस्ट किसी चैनल की नहीं है। अपने चैनल की कोई पोस्ट फ़ॉरवर्ड करें।' };
    return { kind: 'id', val: toFullChannelId(fwd.id) };
  }
  if (fo.type && fo.type !== 'channel') return { kind: 'err', val: '❌ यह पोस्ट किसी चैनल की नहीं है। अपने चैनल की कोई पोस्ट फ़ॉरवर्ड करें।' };
  const t = String(text || '').trim();
  if (!t) return { kind: 'err', val: '' };
  if (/(?:t\.me|telegram\.me|telegram\.dog)\/(?:\+|joinchat\/)/i.test(t))
    return {
      kind: 'err',
      val: '❌ इनवाइट लिंक (t.me/+…) से बोट चैनल नहीं ढूँढ सकता।\nचैनल की कोई पोस्ट यहाँ फ़ॉरवर्ड करें, या पोस्ट का लिंक भेजें (पोस्ट दबाकर रखें → Copy Link, जैसे t.me/c/123…/5)।',
    };
  let m = t.match(/(?:t\.me|telegram\.me)\/c\/(\d{5,})/i);
  if (m) return { kind: 'id', val: '-100' + m[1] };
  m = t.replace(/\s+/g, '').match(/^-?(?:100)?(\d{6,})$/);
  if (m) return { kind: 'id', val: toFullChannelId(t) };
  m = t.match(/(?:t\.me|telegram\.me)\/(?:s\/)?([A-Za-z][A-Za-z0-9_]{3,31})/i) || t.match(/^@([A-Za-z][A-Za-z0-9_]{3,31})$/);
  if (m) return { kind: 'user', val: m[1] };
  return { kind: 'err', val: '❌ समझ नहीं आया। चैनल की कोई पोस्ट फ़ॉरवर्ड करें, या @username / t.me लिंक / -100… ID भेजें।' };
}

/** Bot API checks (read-only): exists, is a channel, bot is admin, not protected, not already linked. */
async function verifyChannelForCourse(ref: { kind: string; val: string }): Promise<{ ok: boolean; id?: string; title?: string; err?: string; canPost?: boolean }> {
  const u = botUsername();
  const chatRef = ref.kind === 'user' ? '@' + ref.val : ref.val;
  const g = await tgApi('getChat', { chat_id: chatRef });
  if (!g?.ok) {
    if (ref.kind === 'user') return { ok: false, err: `❌ चैनल नहीं मिला: @${ref.val}\nusername सही है? प्राइवेट चैनल हो तो उसकी कोई पोस्ट फ़ॉरवर्ड करें।` };
    return {
      ok: false,
      err: `❌ चैनल नहीं मिला (ID ${ref.val})।\nया तो ID गलत है, या @${u} अभी उस चैनल में जोड़ा ही नहीं गया।\nपहले चैनल → Administrators → Add Admin → @${u} → Save करें।`,
    };
  }
  const ch = g.result || {};
  if (ch.type !== 'channel') return { ok: false, err: `❌ यह चैनल नहीं, ${String(ch.type).includes('group') ? 'ग्रुप' : 'चैट'} है। सिर्फ़ चैनल को कोर्स बनाया जा सकता है।` };
  const id = toFullChannelId(ch.id);
  const title = String(ch.title || id).trim();
  if (id === toFullChannelId(botState.channelId) && !addChanTestOpts.allowStorage)
    return { ok: false, id, title, err: `ℹ️ “${title}” आपका मुख्य स्टोरेज चैनल है — इसकी वीडियो पहले से वेबसाइट पर आती हैं।` };
  const botId = Number(String(botState.botToken || '').split(':')[0]);
  const mb = await tgApi('getChatMember', { chat_id: id, user_id: botId });
  const st = mb?.ok ? String(mb.result?.status || '') : '';
  noteSeenChannel({ id, title, type: 'channel' }, st || 'left');
  if (st !== 'administrator' && st !== 'creator')
    return { ok: false, id, title, err: `❌ @${u} इस चैनल “${title}” में एडमिन नहीं है।\nचैनल → Administrators → Add Admin → @${u} → Save, फिर दोबारा कोशिश करें।` };
  if (ch.has_protected_content)
    return {
      ok: false,
      id,
      title,
      err: `❌ “${title}” में “Restrict saving content” चालू है, इसलिए बोट वीडियो कॉपी नहीं कर सकता।\nचैनल → Edit → Restrict saving content बंद करें, फिर दोबारा कोशिश करें।`,
    };
  const linked = linkStore.channels[id];
  if (linked) return { ok: false, id, title, err: `ℹ️ यह चैनल पहले से जुड़ा है — कोर्स: “${linked.course}”` };
  if (!botState.channelId) return { ok: false, id, title, err: '⚠️ मुख्य स्टोरेज चैनल सेट नहीं है।' };
  return { ok: true, id, title, canPost: mb.result?.can_post_messages !== false };
}

function addChannelCandidates(): Array<{ id: string; title: string }> {
  return Object.entries(seenChannels)
    .filter(([id, v]) => (v.status === 'administrator' || v.status === 'creator') && !linkStore.channels[id] && id !== toFullChannelId(botState.channelId))
    .sort((a, b) => String(b[1].at).localeCompare(String(a[1].at)))
    .slice(0, 12)
    .map(([id, v]) => ({ id, title: v.title }));
}

async function showAddChannelScreen(chatId: number | string, editMsgId?: number, head = '') {
  pendingAddChannelByChat.set(String(chatId), { step: 'ref', at: Date.now() });
  const u = botUsername();
  const cands = addChannelCandidates();
  const text = [
    ...(head ? [head, ''] : []),
    `<b>➕ Add Channel as Course</b>`,
    ``,
    `<b>Step 1:</b> Apne channel me bot ko admin banao:`,
    `Channel → Administrators → Add Admin → <code>@${htmlEsc(u)}</code> → Save`,
    ``,
    `<b>Step 2:</b> Inme se koi ek karo:`,
    cands.length ? `• Neeche list me channel tap karo` : `• (List me abhi koi naya channel nahi — bot ko admin banate hi yahan aayega)`,
    `• Ya us channel ki <b>koi bhi post yahan forward</b> karo`,
    `• Ya channel ka <code>@username</code> / t.me link / <code>-100…</code> ID bhejo`,
    ``,
    `Phir course ka naam poochunga. Channel ki saari videos + PDFs website par aa jayengi, aur nayi videos apne aap judengi.`,
  ].join('\n');
  const rows: any[][] = cands.map((c) => [{ text: `📺 ${c.title.slice(0, 40)}`, callback_data: `cb:achp:${c.id}` }]);
  rows.push([
    { text: '🔄 Refresh List', callback_data: 'cb:ach' },
    { text: '❌ Cancel', callback_data: 'cb:panel' },
  ]);
  if (editMsgId) await editTelegramMessage(chatId, editMsgId, text, { inline_keyboard: rows });
  else await sendTelegramMessage(chatId, text, { inline_keyboard: rows });
}

async function addChannelCheck(chatId: number | string, ref: { kind: 'id' | 'user' | 'err'; val: string }, editMsgId?: number) {
  const v = await verifyChannelForCourse(ref);
  const say = async (t: string, kb: any) => (editMsgId ? editTelegramMessage(chatId, editMsgId, t, kb) : sendTelegramMessage(chatId, t, kb));
  if (!v.ok) {
    pendingAddChannelByChat.set(String(chatId), { step: 'ref', at: Date.now() });
    return say(htmlEsc(v.err) + `\n\n<i>Doosra channel bhejna ho to post forward karo / @username / ID bhejo.</i>`, {
      inline_keyboard: [[{ text: '🔄 Try Again', callback_data: 'cb:ach' }, { text: '⬅️ Back to Panel', callback_data: 'cb:panel' }]],
    });
  }
  pendingAddChannelByChat.set(String(chatId), { step: 'name', id: v.id, title: v.title, at: Date.now() });
  const warn = v.canPost ? '' : `\n⚠️ Bot ke paas <b>Post Messages</b> permission nahi hai — import chalega, par ye permission ON rakhna behtar hai.`;
  return say(
    `<b>✅ Channel verified:</b> ${htmlEsc(v.title)}\n🆔 <code>${v.id}</code>${warn}\n\n<b>Course ka naam bhejo</b> (website par yahi dikhega),\nya neeche button dabao — naam = channel ka naam.`,
    {
      inline_keyboard: [
        [{ text: `✅ Use "${String(v.title).slice(0, 40)}"`, callback_data: `cb:achn:${v.id}` }],
        [{ text: '❌ Cancel', callback_data: 'cb:panel' }],
      ],
    }
  );
}

function captionMeta(caption: string): { course?: string; subject?: string; topic?: string; title?: string } {
  const out: any = {};
  for (const seg of String(caption || '').split(/\n|\|/)) {
    const m = seg.trim().match(/^.*?\b(course|subject|topic|title|name|lecture|class)\s*:\s*(.+)$/i);
    if (!m) continue;
    const k = m[1].toLowerCase();
    const v = m[2].trim().slice(0, 150);
    if (!v) continue;
    if (k === 'course' || k === 'subject' || k === 'topic') out[k] = sanitizeMetadataValue(v, k);
    else if (!out.title) out.title = sanitizeMetadataValue(v, 'title');
  }
  return out;
}
function mediaKind(m: any): { kind: 'video' | 'pdf' | null; doc: any; fileName: string; durationSec: number } {
  const doc = (m?.media as any)?.document;
  let fileName = '';
  let durationSec = 0;
  let hasVideoAttr = false;
  if (doc && Array.isArray(doc.attributes)) {
    for (const a of doc.attributes) {
      if (a.className === 'DocumentAttributeFilename' && a.fileName) fileName = String(a.fileName);
      if (a.className === 'DocumentAttributeVideo') {
        hasVideoAttr = true;
        if (a.duration) durationSec = Number(a.duration);
      }
    }
  }
  if (!doc) return { kind: null, doc, fileName, durationSec };
  const isVideo = String(doc.mimeType || '').startsWith('video/') || hasVideoAttr;
  const isPdf = !isVideo && (String(doc.mimeType || '').toLowerCase() === 'application/pdf' || fileName.toLowerCase().endsWith('.pdf'));
  return { kind: isVideo ? 'video' : isPdf ? 'pdf' : null, doc, fileName, durationSec };
}

/** Every video/PDF post of a channel (bots can't read history: probe ids in windows of 100). */
async function scanChannelMedia(client: any, chatId: string): Promise<Array<{ id: number; kind: 'video' | 'pdf'; caption: string; fileName: string; docId: string }>> {
  const out: Array<{ id: number; kind: 'video' | 'pdf'; caption: string; fileName: string; docId: string }> = [];
  const win = async (start: number) => {
    const ids = Array.from({ length: 100 }, (_, i) => start + i);
    const msgs: any[] = await client.getMessages(chatId, { ids });
    return (msgs || []).filter((m) => m && m.className !== 'MessageEmpty');
  };
  const take = (msgs: any[]) => {
    for (const m of msgs) {
      const k = mediaKind(m);
      if (k.kind) out.push({ id: m.id, kind: k.kind, caption: String(m.message || ''), fileName: k.fileName, docId: k.doc?.id ? String(k.doc.id) : '' });
    }
  };
  let start = 1;
  let found = 0;
  let empties = 0;
  let mustReach = 0; // after a jump probe found posts further ahead, scan every window up to there
  for (let guard = 0; guard < 6000; guard++) {
    const got = await win(start);
    if (got.length) {
      take(got);
      found = Math.max(found, ...got.map((m) => m.id));
      empties = 0;
    } else if (start > mustReach && ++empties >= 3) {
      let next = 0;
      for (const j of [500, 2000, 10000, 50000]) {
        const ahead = await win(found + j);
        if (ahead.length) {
          next = found + j + 100;
          break;
        }
      }
      if (!next) break;
      mustReach = next;
      empties = 0;
    }
    start += 100;
  }
  const seen = new Set<number>();
  return out.filter((x) => (seen.has(x.id) ? false : (seen.add(x.id), true))).sort((a, b) => a.id - b.id);
}

/** Copy source posts into the storage channel and put them on the site under `course`. Returns counts. */
async function copyIntoStorage(
  srcId: string,
  items: Array<{ id: number; kind: 'video' | 'pdf'; caption: string; fileName: string; docId: string }>,
  course: string,
  progress?: (done: number, total: number) => Promise<void>
): Promise<{ videos: number; pdfs: number; failed: number; newIds: number[] }> {
  const client = await getMtprotoClient();
  const storage = botState.channelId;
  const onSite = (mid: number) => syncedLecturesQueue.some((l) => l.telegramMessageId === mid) || syncedPdfsQueue.some((p) => p.telegramMessageId === mid);
  const todo = items.filter((x) => {
    const prev = linkStore.copies[`${srcId}:${x.id}`];
    return !(prev && onSite(Number(prev))); // copied before and still on the site → skip
  });
  const res = { videos: 0, pdfs: 0, failed: 0, newIds: [] as number[] };
  if (!client || !storage) {
    res.failed = todo.length;
    return res;
  }
  for (let i = 0; i < todo.length; i += 50) {
    const batch = todo.slice(i, i + 50);
    let r: any = null;
    for (let attempt = 0; attempt < 4; attempt++) {
      r = await tgApi('copyMessages', { chat_id: storage, from_chat_id: srcId, message_ids: batch.map((b) => b.id), disable_notification: true });
      if (r?.ok) break;
      const wait = Number(r?.parameters?.retry_after || 0);
      if (!wait) break;
      await new Promise((ok) => setTimeout(ok, Math.min(wait, 60) * 1000 + 500));
    }
    const newIds: number[] = r?.ok && Array.isArray(r.result) ? r.result.map((x: any) => Number(x.message_id)).filter(Boolean) : [];
    if (!newIds.length) {
      res.failed += batch.length;
      console.warn('[addchan] copyMessages failed', r?.description);
      continue;
    }
    const msgs: any[] = await client.getMessages(storage, { ids: newIds });
    const byDoc = new Map<string, (typeof batch)[number]>();
    for (const b of batch) if (b.docId) byDoc.set(b.docId, b);
    const fresh: Array<{ m: any; src: (typeof batch)[number] }> = [];
    for (const m of msgs || []) {
      if (!m || m.className === 'MessageEmpty') continue;
      const k = mediaKind(m);
      const src = k.doc?.id ? byDoc.get(String(k.doc.id)) : undefined;
      if (!k.kind || !src) continue;
      fresh.push({ m, src });
    }
    // all mutations in one synchronous block, then push the cloud state at once
    for (const { m, src } of fresh) {
      const k = mediaKind(m);
      const meta = captionMeta(src.caption);
      const fallbackTitle = (src.caption.split('\n').map((s) => s.trim()).find((s) => s && !/^(course|subject|topic|title|name)\s*:/i.test(s)) || src.fileName.replace(/\.[^/.]+$/, '') || `Lecture #${src.id}`).slice(0, 150);
      const ov: MediaOverride = {
        courseId: sanitizeMetadataValue(meta.course || course, 'course'),
        subjectId: sanitizeMetadataValue(meta.subject || ADD_SUBJECT, 'subject'),
        topicId: sanitizeMetadataValue(meta.topic || ADD_TOPIC, 'topic'),
        title: meta.title || fallbackTitle,
      };
      const msgId = Number(m.id);
      const doc = k.doc;
      const fileSize = Number(doc.size || 0);
      if (k.kind === 'video') {
        videoOverridesMap.set(msgId, ov);
        const docIdStr = doc.id ? String(doc.id) : '';
        const accessHashStr = doc.accessHash ? String(doc.accessHash) : '';
        const fileRefB64Str = doc.fileReference ? Buffer.from(doc.fileReference).toString('base64') : '';
        const dcIdNum = Number(doc.dcId || 5);
        mtprotoMediaCache.set(msgId, {
          media: m.media,
          location:
            docIdStr && accessHashStr && fileRefB64Str
              ? new Api.InputDocumentFileLocation({ id: bigInt(docIdStr), accessHash: bigInt(accessHashStr), fileReference: Buffer.from(fileRefB64Str, 'base64'), thumbSize: '' })
              : undefined,
          dcId: dcIdNum,
          chatId: storage,
          size: fileSize,
          mimeType: doc.mimeType || 'video/mp4',
        });
        const durationSec = k.durationSec || 900;
        if (!syncedLecturesQueue.some((l) => l.telegramMessageId === msgId)) {
          syncedLecturesQueue.push({
            id: makeOpaqueVideoId(msgId),
            opaqueId: makeOpaqueVideoId(msgId),
            courseId: ov.courseId!,
            subjectId: ov.subjectId!,
            topicId: ov.topicId!,
            title: ov.title!,
            description: ov.title!,
            duration: formatDurationSeconds(durationSec),
            durationSeconds: durationSec,
            orderIndex: msgId,
            telegramMessageId: msgId,
            telegramChatId: storage,
            telegramFileId: '',
            telegramFileHash: `tg_live_msg_${msgId}`,
            fileSize,
            dcId: dcIdNum,
            docId: docIdStr,
            accessHash: accessHashStr,
            fileRefB64: fileRefB64Str,
            videoStreamType: 'proxy_mtproto',
            noteTitle: `${ov.title!.replace(/[^a-zA-Z0-9_\-]/g, '_').slice(0, 40)}_Notes.pdf`,
            noteTelegramFileHash: `tg_note_msg_${msgId}`,
            notePageCount: 10,
            noteContentMarkdown: `# ${ov.title}`,
            syncedAt: new Date().toISOString(),
          });
        }
        res.videos++;
      } else {
        pdfOverridesMap.set(msgId, ov);
        mtprotoMediaCache.set(msgId, { media: m.media, size: fileSize, mimeType: 'application/pdf' });
        if (!syncedPdfsQueue.some((p) => p.telegramMessageId === msgId)) {
          syncedPdfsQueue.push({
            id: makeOpaquePdfId(msgId),
            opaqueId: makeOpaquePdfId(msgId),
            courseId: ov.courseId!,
            subjectId: ov.subjectId!,
            topicId: ov.topicId!,
            title: ov.title!,
            orderIndex: msgId,
            telegramMessageId: msgId,
            telegramChatId: storage,
            telegramFileId: '',
            fileSize,
            syncedAt: new Date().toISOString(),
          });
        }
        res.pdfs++;
      }
      linkStore.copies[`${srcId}:${src.id}`] = msgId;
      res.newIds.push(msgId);
    }
    res.failed += batch.length - fresh.length;
    saveVideoOverrides();
    savePdfOverrides();
    saveSyncedLecturesToDisk();
    saveSyncedPdfsToDisk();
    saveLinkStore();
    await pushCloudStateToTelegram();
    if (progress) await progress(Math.min(i + batch.length, todo.length), todo.length).catch(() => {});
    if (i + 50 < todo.length) await new Promise((ok) => setTimeout(ok, 1500));
  }
  // a cloud-state pull racing the push could drop them from memory: check twice and re-apply
  const ensure = async () => {
    const missing = res.newIds.filter(
      (id) => !syncedLecturesQueue.some((l) => l.telegramMessageId === id) && !syncedPdfsQueue.some((p) => p.telegramMessageId === id)
    );
    if (missing.length) {
      console.warn('[addchan] re-applying', missing.length, 'items after a cloud pull');
      await syncChannelStateWithTelegram(true, missing).catch(() => {});
      await pushCloudStateToTelegram().catch(() => {});
    }
  };
  setTimeout(() => ensure().catch(() => {}), 4000);
  setTimeout(() => ensure().catch(() => {}), 20000);
  return res;
}

async function createCourseFromChannel(chatId: number | string, id: string, name: string, editMsgIdIn?: number) {
  let editMsgId = editMsgIdIn;
  const v = await verifyChannelForCourse({ kind: 'id', val: id });
  const say = async (t: string, kb?: any) => (editMsgId ? editTelegramMessage(chatId, editMsgId, t, kb) : sendTelegramMessage(chatId, t, kb));
  if (!v.ok) {
    return say(htmlEsc(v.err), { inline_keyboard: [[{ text: '🔄 Try Again', callback_data: 'cb:ach' }, { text: '⬅️ Back to Panel', callback_data: 'cb:panel' }]] });
  }
  pendingAddChannelByChat.delete(String(chatId));
  const course = sanitizeMetadataValue(String(name || v.title || 'New Course').replace(/\s+/g, ' ').trim().slice(0, 80), 'course');
  const client = await getMtprotoClient();
  if (!client) return say('⚠️ टेलीग्राम कनेक्शन अभी तैयार नहीं है, 1 मिनट बाद फिर कोशिश करें।');
  const firstId = await say(`⏳ <b>${htmlEsc(course)}</b>: channel ki videos dhoondh raha hoon…`);
  if (!editMsgId && typeof firstId === 'number' && firstId) editMsgId = firstId; // later updates edit this one message
  let items: Awaited<ReturnType<typeof scanChannelMedia>> = [];
  try {
    items = await scanChannelMedia(client, v.id!);
  } catch (e: any) {
    return say(`⚠️ बोट चैनल की पोस्ट पढ़ नहीं पाया (${htmlEsc(e?.errorMessage || e?.message || e)})। 1 मिनट बाद फिर कोशिश करें।`, {
      inline_keyboard: [[{ text: '🔄 Try Again', callback_data: 'cb:ach' }]],
    });
  }
  if (addChanTestOpts.onlyIds) items = items.filter((x) => addChanTestOpts.onlyIds!.includes(x.id));
  if (!courseNameTaken(course)) {
    const code =
      course.split(/\s+/).map((w: string) => w[0]).join('').toUpperCase().slice(0, 3) || 'NEW';
    siteConfig.customCourses.push({ id: 'custom_' + course.toLowerCase().replace(/[^a-z0-9]+/g, '_'), name: course, code, color: 'var(--c1)' });
    saveSiteConfig(siteConfig);
  }
  linkStore.channels[v.id!] = { id: v.id!, title: v.title!, course, addedAt: new Date().toISOString(), imported: 0 };
  saveLinkStore();
  const r = await copyIntoStorage(v.id!, items, course, async (done, total) => {
    if (total > 50) await say(`⏳ <b>${htmlEsc(course)}</b>: ${done}/${total} copy ho gayi…`);
  });
  linkStore.channels[v.id!].imported = r.videos + r.pdfs;
  if (!r.videos && !r.pdfs && r.failed) delete linkStore.channels[v.id!]; // nothing copied: leave it un-linked so a retry works
  saveLinkStore();
  pushCloudStateToTelegram().catch(() => {});
  console.log(`[addchan] linked ${v.id} "${v.title}" as course "${course}": ${r.videos} videos, ${r.pdfs} pdfs, ${r.failed} failed`);
  if (!r.videos && !r.pdfs && r.failed)
    return say(`⚠️ “${htmlEsc(v.title)}” की ${r.failed} पोस्ट वेबसाइट पर कॉपी नहीं हो पाईं। 1 मिनट बाद फिर कोशिश करें।`, {
      inline_keyboard: [[{ text: '🔄 Try Again', callback_data: `cb:achp:${v.id}` }, { text: '⬅️ Back to Panel', callback_data: 'cb:panel' }]],
    });
  return say(
    [
      `<b>🎓 Course added: ${htmlEsc(course)}</b>`,
      `📺 Channel: ${htmlEsc(v.title)}`,
      `🎬 Videos: <b>${r.videos}</b> · 📄 PDFs: <b>${r.pdfs}</b>${r.failed ? ` · ⚠️ ${r.failed} copy nahi hui` : ''}`,
      ``,
      `Ab is channel me jo nayi video/PDF post karoge, wo apne aap website par aa jayegi.`,
      `<i>Caption me likh sakte ho:</i>`,
      `<code>Subject: Maths\nTopic: Percentage\nTitle: Class 1</code>`,
    ].join('\n'),
    {
      inline_keyboard: [
        [{ text: '📚 Courses', callback_data: 'cb:courses' }, { text: '➕ Add Another Channel', callback_data: 'cb:ach' }],
        [{ text: '👑 Back to Main Admin Panel', callback_data: 'cb:panel' }],
      ],
    }
  );
}

/** A new post in a linked channel → copy into storage → on the site under that channel's course. */
async function handleLinkedChannelPost(post: any) {
  const id = toFullChannelId(post?.chat?.id);
  const link = linkStore.channels[id];
  if (!link) return;
  const isPdf = post.document && (String(post.document.mime_type || '').toLowerCase() === 'application/pdf' || String(post.document.file_name || '').toLowerCase().endsWith('.pdf'));
  const isVideo = post.video || String(post.document?.mime_type || '').startsWith('video/');
  if (!isPdf && !isVideo) return;
  const client = await getMtprotoClient();
  if (!client) return;
  const msgs: any[] = await client.getMessages(id, { ids: [Number(post.message_id)] });
  const m = (msgs || [])[0];
  const k = mediaKind(m);
  if (!m || !k.kind) return;
  const item = { id: Number(post.message_id), kind: k.kind, caption: String(post.caption || m.message || ''), fileName: k.fileName, docId: k.doc?.id ? String(k.doc.id) : '' };
  const r = await copyIntoStorage(id, [item], link.course);
  link.imported = (link.imported || 0) + r.videos + r.pdfs;
  saveLinkStore();
  if (r.newIds.length) {
    const ov = (k.kind === 'video' ? videoOverridesMap : pdfOverridesMap).get(r.newIds[0]) || {};
    await dmOwner(
      `${k.kind === 'video' ? '🎬' : '📄'} <b>Nayi ${k.kind === 'video' ? 'video' : 'PDF'} website par:</b> ${htmlEsc(ov.title)}\n📚 ${htmlEsc(ov.courseId)} › ${htmlEsc(ov.subjectId)} › ${htmlEsc(ov.topicId)}\n<i>(channel: ${htmlEsc(link.title)})</i>`
    );
  } else {
    await dmOwner(`⚠️ “${htmlEsc(link.title)}” ki nayi post website par copy nahi ho payi. /admin → 🔄 Sync ya dobara post karke dekho.`);
  }
}

async function handleBotChatMember(u: any) {
  const chat = u?.chat || {};
  if (chat.type !== 'channel') return;
  const status = String(u?.new_chat_member?.status || '');
  const id = toFullChannelId(chat.id);
  noteSeenChannel(chat, status, u?.from?.id);
  if (id === toFullChannelId(botState.channelId)) return;
  if (status === 'administrator') {
    if (linkStore.channels[id]) return;
    const by = u?.from && String(u.from.id) !== primaryOwnerId() ? ` (${htmlEsc(u.from.first_name || '')}${u.from.username ? ' @' + htmlEsc(u.from.username) : ''} ne banaya)` : '';
    await dmOwner(`📺 Mujhe channel “${htmlEsc(chat.title || id)}” me admin banaya gaya${by}.\nIse website par course banana hai? Tap karo, phir naam poochunga.`, {
      inline_keyboard: [[{ text: '➕ Add as Course', callback_data: `cb:achp:${id}` }], [{ text: '🚫 Ignore', callback_data: 'cb:achx' }]],
    });
  } else if ((status === 'left' || status === 'kicked' || status === 'member') && linkStore.channels[id]) {
    await dmOwner(`⚠️ Bot ab “${htmlEsc(chat.title || id)}” me admin nahi hai — is channel ki nayi videos website par nahi aayengi. Purani videos site par rahengi.`);
  }
}
/* =================== end ADD CHANNEL =================== */

async function handleTelegramUpdate(update: any) {
  botState.lastUpdateAt = new Date().toISOString();

  // ➕ Add Channel: bot added/removed as admin somewhere, and posts of linked channels (not the storage channel)
  if (update.my_chat_member) {
    await handleBotChatMember(update.my_chat_member);
    return;
  }
  const linkedPost = update.channel_post || update.edited_channel_post;
  if (linkedPost?.chat && toFullChannelId(linkedPost.chat.id) !== toFullChannelId(botState.channelId)) {
    if (linkStore.channels[toFullChannelId(linkedPost.chat.id)]) {
      if (update.channel_post) await handleLinkedChannelPost(linkedPost);
      return;
    }
    if (update.channel_post) noteSeenChannel(linkedPost.chat);
  }

  if (update.callback_query) {
    await handleTelegramCallbackQuery(update.callback_query);
    return;
  }

  const msg = update.message || update.channel_post || update.edited_channel_post;
  if (!msg) return;

  const chatId = msg.chat?.id;
  const fromUserId = msg.from?.id;
  const text = (msg.text || '').trim();
  if (text.startsWith('#PP_CLOUD_STATE_')) return;
  const caption = (msg.caption || '').trim();
  const messageId = msg.message_id || Math.floor(Date.now() / 1000);

  // STRICT OWNER / ADMIN CHECK — Block any stranger from accessing the bot or uploading media!
  if (!(await isAuthorizedBotAdmin(fromUserId, chatId))) {
    if (msg.chat?.type === 'private') {
      await sendTelegramMessage(
        chatId,
        `⛔ <b>Access Denied!</b>\nYe Bot sirf authorized <b>Owner / Channel Admin</b> ke liye restricted hai.`
      );
    }
    return;
  }

  // 1. Bot Admin Commands (/start, /admin, /panel, /sync, /videos, /pdfs)
  if (
    text.startsWith('/start') ||
    text.startsWith('/admin') ||
    text.startsWith('/panel') ||
    text.startsWith('/menu')
  ) {
    pendingBotSettingByChat.delete(String(chatId));
    pendingRenameOnlyByChat.delete(String(chatId));
    pendingEditVideoByChat.delete(String(chatId));
    pendingRenamePdfByChat.delete(String(chatId));
    pendingEditPdfByChat.delete(String(chatId));
    pendingAddChannelByChat.delete(String(chatId));
    await syncChannelStateWithTelegram();
    const { text: panelText, keyboard } = buildAdminPanelMessage();
    await sendTelegramMessage(chatId, panelText, keyboard);
    return;
  }

  if (text.startsWith('/sync')) {
    const res = await syncChannelStateWithTelegram(true);
    const { text: panelText, keyboard } = buildAdminPanelMessage();
    await sendTelegramMessage(
      chatId,
      `<b>🔄 Channel Sync Complete!</b> (Videos: ${res.totalActive}, PDFs: ${res.totalPdfs}, Removed: ${res.removedCount})\n\n` +
        panelText,
      keyboard
    );
    return;
  }

  // ➕ Add Channel as Course (owner DM only)
  if (msg.chat?.type === 'private') {
    if (/^\/add_?channel\b/i.test(text)) {
      await showAddChannelScreen(chatId);
      return;
    }
    const pac = pendingAddChannelByChat.get(String(chatId));
    if (pac && Date.now() - pac.at > 15 * 60 * 1000) pendingAddChannelByChat.delete(String(chatId));
    else if (pac) {
      if (/^\/cancel\b/i.test(text)) {
        pendingAddChannelByChat.delete(String(chatId));
        const { text: panelText, keyboard } = buildAdminPanelMessage();
        await sendTelegramMessage(chatId, `❌ Cancelled\n\n` + panelText, keyboard);
        return;
      }
      const isFwd = Boolean(msg.forward_origin || msg.forward_from_chat);
      if (text.startsWith('/')) {
        pendingAddChannelByChat.delete(String(chatId)); // another command ends the add-channel step
      } else if (pac.step === 'name' && !isFwd) {
        if (!text) {
          await sendTelegramMessage(chatId, 'Course ka naam bhejo (ya /cancel).');
          return;
        }
        await createCourseFromChannel(chatId, String(pac.id), text);
        return;
      } else {
        const ref = parseChannelRef(msg, text);
        if (ref.kind === 'err') {
          await sendTelegramMessage(chatId, ref.val ? htmlEsc(ref.val) : 'Channel ki koi post forward karo, ya @username / t.me link / -100… ID bhejo. (/cancel)');
          return;
        }
        await addChannelCheck(chatId, ref);
        return;
      }
    }
  }

  // 2. Handle Photo Upload for Course Banner or Website Logo (served via Opaque Asset URL!)
  if (Array.isArray(msg.photo) && msg.photo.length > 0) {
    const bestPhoto = msg.photo[msg.photo.length - 1];
    const photoFileId = bestPhoto.file_id;
    const resolved = await resolveTelegramFileUrl(photoFileId);
    const opaquePhotoUrl = registerOpaqueAssetId(photoFileId);
    const pendingSetting = pendingBotSettingByChat.get(String(chatId)) || '';

    if (pendingSetting === 'logo' || /^logo$/i.test(caption)) {
      siteConfig.logoUrl = opaquePhotoUrl;
      saveSiteConfig(siteConfig);
      pendingBotSettingByChat.delete(String(chatId));
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>🎨 Website Logo Updated Successfully!</b>\n\n` + panelText,
        keyboard
      );
      return;
    }

    let targetCourse = '';
    if (pendingSetting.startsWith('banner:')) {
      targetCourse = pendingSetting.replace('banner:', '').trim();
      pendingBotSettingByChat.delete(String(chatId));
    } else if (/^(?:banner|course)\s*:\s*(.+)$/i.test(caption)) {
      const m = caption.match(/^(?:banner|course)\s*:\s*(.+)$/i);
      if (m) targetCourse = m[1].trim();
    } else if (caption) {
      targetCourse = caption.trim();
    } else {
      targetCourse = botState.defaultCourse || 'SSC CGL';
    }

    if (targetCourse && resolved) {
      courseBannersMap.set(targetCourse, opaquePhotoUrl);
      saveCourseBanners();
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>🖼️ 3D Course Banner Updated for "${targetCourse}"!</b>\nAb Home Page par is course ke card par ye naya banner dikhega.\n\n` +
          panelText,
        keyboard
      );
      return;
    }
  }

  // 3. Handle Pending Bot Settings (Web Name, Logo Text, Force Join Link, Notice, Watermark, Add Course)
  const activeSetting = pendingBotSettingByChat.get(String(chatId));
  if (activeSetting && text && !text.startsWith('/')) {
    pendingBotSettingByChat.delete(String(chatId));

    if (activeSetting === 'appName') {
      siteConfig.appName = text;
      saveSiteConfig(siteConfig);
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>✅ Website Name Changed to "${text}"!</b>\n\n` + panelText,
        keyboard
      );
      return;
    }

    if (activeSetting === 'logo') {
      if (text.startsWith('http://') || text.startsWith('https://') || text.startsWith('data:')) {
        siteConfig.logoUrl = text;
      } else {
        siteConfig.logoUrl = '';
        siteConfig.logoText = text.slice(0, 3);
      }
      saveSiteConfig(siteConfig);
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>✅ Website Logo Updated!</b>\n\n` + panelText,
        keyboard
      );
      return;
    }

    if (activeSetting === 'forceJoinUrl') {
      siteConfig.forceJoinChannelUrl = text.startsWith('@')
        ? `https://t.me/${text.slice(1)}`
        : text;
      siteConfig.forceJoinEnabled = true;
      saveSiteConfig(siteConfig);
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>🔒 Force Join Channel Link Set &amp; Activated!</b>\nLink: <code>${siteConfig.forceJoinChannelUrl}</code>\n\n` +
          panelText,
        keyboard
      );
      return;
    }

    if (activeSetting === 'announcementText') {
      siteConfig.announcementText = text;
      siteConfig.announcementEnabled = true;
      saveSiteConfig(siteConfig);
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>📢 Top Announcement Updated &amp; Enabled!</b>\n\n` + panelText,
        keyboard
      );
      return;
    }

    if (activeSetting === 'watermarkText') {
      siteConfig.watermarkText = text.toLowerCase() === 'off' ? '' : text;
      saveSiteConfig(siteConfig);
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>🛡️ Security Watermark Updated!</b>\n\n` + panelText,
        keyboard
      );
      return;
    }

    if (activeSetting === 'addCourse') {
      const id = 'custom_' + text.toLowerCase().replace(/[^a-z0-9]+/g, '_');
      const code =
        text
          .split(/\s+/)
          .map((w: string) => w[0])
          .join('')
          .toUpperCase()
          .slice(0, 3) || 'NEW';
      if (!siteConfig.customCourses.some((c) => c.name.toLowerCase() === text.toLowerCase())) {
        siteConfig.customCourses.push({
          id,
          name: text,
          code,
          color: 'var(--c1)',
        });
        saveSiteConfig(siteConfig);
      }
      botState.defaultCourse = text;
      saveRuntimeConfig(botState);
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>✅ New Course "${text}" Added to Home Page &amp; Set as Default Target!</b>\n\n` +
          panelText,
        keyboard
      );
      return;
    }

    if (activeSetting.startsWith('banner:')) {
      const cName = activeSetting.replace('banner:', '').trim();
      courseBannersMap.set(cName, text);
      saveCourseBanners();
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>🖼️ Banner Updated for "${cName}"!</b>\n\n` + panelText,
        keyboard
      );
      return;
    }
  }

  // 4A. Handle Quick Rename Video Title Flow
  const pendingRenameMsgId = pendingRenameOnlyByChat.get(String(chatId));
  if (pendingRenameMsgId && text && !text.startsWith('/')) {
    pendingRenameOnlyByChat.delete(String(chatId));
    const targetLecture = syncedLecturesQueue.find(
      (l) => l.telegramMessageId === pendingRenameMsgId
    );
    if (targetLecture) {
      const cleanTitle = sanitizeMetadataValue(text, 'title');
      applyVideoRenameAndOverride(targetLecture, { title: cleanTitle });
      const { text: cardText, keyboard } = buildVideoControlCard(targetLecture);
      await sendTelegramMessage(
        chatId,
        `<b>✅ Video Name Changed to: "${cleanTitle}"!</b>\n\n` + cardText,
        keyboard,
        messageId
      );
      return;
    }
  }

  // 4B. Handle Quick Rename PDF Title Flow
  const pendingRenamePdfMsgId = pendingRenamePdfByChat.get(String(chatId));
  if (pendingRenamePdfMsgId && text && !text.startsWith('/')) {
    pendingRenamePdfByChat.delete(String(chatId));
    const targetPdf = syncedPdfsQueue.find(
      (p) => p.telegramMessageId === pendingRenamePdfMsgId
    );
    if (targetPdf) {
      const cleanTitle = sanitizeMetadataValue(text, 'title');
      applyPdfRenameAndOverride(targetPdf, { title: cleanTitle });
      const { text: cardText, keyboard } = buildPdfControlCard(targetPdf);
      await sendTelegramMessage(
        chatId,
        `<b>✅ PDF Name Changed to: "${cleanTitle}"!</b>\n\n` + cardText,
        keyboard,
        messageId
      );
      return;
    }
  }

  // 5A. Handle PDF Document Upload (Just like Video Upload!)
  const isPdfDoc =
    msg.document &&
    (String(msg.document.mime_type || '').toLowerCase() === 'application/pdf' ||
      String(msg.document.file_name || '')
        .toLowerCase()
        .endsWith('.pdf'));

  if (isPdfDoc) {
    const fileId = msg.document.file_id;
    const fileSize = Number(msg.document.file_size || 0);
    const rawCaption =
      caption ||
      msg.document.file_name?.replace(/\.[^/.]+$/, '') ||
      `Class Notes PDF #${messageId}`;

    const parsed = parseTelegramChannelCaption(rawCaption, messageId);
    const opaqueId = makeOpaquePdfId(messageId);

    if (String(chatId).startsWith('-100')) {
      botState.channelId = String(chatId);
      saveRuntimeConfig(botState);
    }

    const newPdf: SyncedTelegramPdf = {
      id: opaqueId,
      opaqueId,
      courseId: parsed.courseId,
      subjectId: parsed.subjectId,
      topicId: parsed.topicId,
      title: parsed.title,
      orderIndex: messageId,
      telegramMessageId: messageId,
      telegramChatId: String(chatId),
      telegramFileId: fileId,
      fileSize,
      syncedAt: new Date().toISOString(),
    };

    const existingIdx = syncedPdfsQueue.findIndex(
      (p) => p.telegramMessageId === messageId
    );
    if (existingIdx >= 0) {
      syncedPdfsQueue[existingIdx] = newPdf;
    } else {
      syncedPdfsQueue.push(newPdf);
    }

    lastUploadedPdfMessageId = messageId;
    lastUploadedMediaType = 'pdf';
    saveSyncedPdfsToDisk();

    // Pre-fetch PDF buffer in RAM for instant canvas rendering
    fetchPdfBufferFromTelegram(newPdf).catch(() => {});

    const { text: cardText, keyboard } = buildPdfControlCard(newPdf);
    await sendTelegramMessage(
      chatId,
      `<b>✅ Protected PDF Website Par Live Ho Gayi!</b>\n<i>(Ye PDF website ke secure Canvas Viewer me khulegi — koi bhi user ise download nahi kar sakta!)</i>\n\n` +
        cardText,
      keyboard,
      messageId
    );
    return;
  }

  // 5B. Handle Video or Video Document Upload
  const videoObj =
    msg.video || (msg.document?.mime_type?.startsWith('video/') ? msg.document : null);
  const docObj = !videoObj && msg.document ? msg.document : null;

  if (videoObj || docObj) {
    const fileId = (videoObj || docObj).file_id;
    const fileSize = Number((videoObj || docObj).file_size || 0);
    const durationSec = videoObj?.duration ? Number(videoObj.duration) : 900;
    const durationStr = formatDurationSeconds(durationSec);
    const rawCaption =
      caption ||
      videoObj?.file_name?.replace(/\.[^/.]+$/, '') ||
      docObj?.file_name?.replace(/\.[^/.]+$/, '') ||
      `Video Class #${messageId}`;

    const parsed = parseTelegramChannelCaption(rawCaption, messageId, durationStr);
    const fileHash = `tg_live_msg_${messageId}`;
    const opaqueId = makeOpaqueVideoId(messageId);
    fileHashToTelegramFileId.set(fileHash, fileId);

    if (String(chatId).startsWith('-100')) {
      botState.channelId = String(chatId);
      saveRuntimeConfig(botState);
    }

    const newSyncedLecture: SyncedTelegramLecture = {
      id: opaqueId,
      opaqueId,
      courseId: parsed.courseId,
      subjectId: parsed.subjectId,
      topicId: parsed.topicId,
      title: parsed.title,
      description: parsed.description,
      duration: parsed.duration,
      durationSeconds: durationSec || parseDurationStringToSec(parsed.duration),
      orderIndex: messageId,
      telegramMessageId: messageId,
      telegramChatId: String(chatId),
      telegramFileId: fileId,
      telegramFileHash: fileHash,
      fileSize,
      videoStreamType: fileSize > 20 * 1024 * 1024 ? 'proxy_mtproto' : 'proxy_botapi',
      noteTitle: `${parsed.title.replace(/[^a-zA-Z0-9_\-]/g, '_').slice(0, 40)}_Notes.pdf`,
      noteTelegramFileHash: `tg_note_msg_${messageId}`,
      notePageCount: parsed.pages,
      noteContentMarkdown: parsed.noteMarkdown,
      syncedAt: new Date().toISOString(),
    };

    const existingIdx = syncedLecturesQueue.findIndex(
      (item) => item.telegramMessageId === messageId
    );
    if (existingIdx >= 0) {
      syncedLecturesQueue[existingIdx] = newSyncedLecture;
    } else {
      syncedLecturesQueue.push(newSyncedLecture);
    }

    lastUploadedVideoMessageId = messageId;
    lastUploadedMediaType = 'video';
    saveSyncedLecturesToDisk();

    if (fileSize <= 20 * 1024 * 1024) {
      resolveTelegramFileUrl(fileId).catch(() => {});
    } else {
      prewarmVideoChunks(messageId, String(chatId)).catch(() => {});
    }

    const { text: cardText, keyboard } = buildVideoControlCard(newSyncedLecture);
    await sendTelegramMessage(
      chatId,
      `<b>✅ Video Website Par Live Ho Gayi!</b>\n<i>(Naam badalne ke liye niche <b>✏️ Quick Rename Title</b> dabayein ya agle message me details bhej dein)</i>\n\n` +
        cardText,
      keyboard,
      messageId
    );
    return;
  }

  // 6. AUTO-DETECT FOLLOW-UP METADATA MESSAGE OR DIRECT REPLY RENAME (FOR BOTH VIDEO & PDF!)
  const replyMsgId = msg.reply_to_message?.message_id;
  const pendingEditVidId = pendingEditVideoByChat.get(String(chatId));
  const pendingEditPdfId = pendingEditPdfByChat.get(String(chatId));

  if (text && (hasExplicitMetadataFields(text) || replyMsgId || pendingEditVidId || pendingEditPdfId)) {
    // Check if this targets a PDF first
    const targetPdfMsgId =
      pendingEditPdfId ||
      (replyMsgId && syncedPdfsQueue.some((p) => p.telegramMessageId === replyMsgId)
        ? replyMsgId
        : null) ||
      (!pendingEditVidId && lastUploadedMediaType === 'pdf' ? lastUploadedPdfMessageId : null);

    if (targetPdfMsgId) {
      const targetPdf = syncedPdfsQueue.find((p) => p.telegramMessageId === targetPdfMsgId);
      if (targetPdf) {
        pendingEditPdfByChat.delete(String(chatId));
        if (!hasExplicitMetadataFields(text)) {
          const cleanTitle = sanitizeMetadataValue(text, 'title');
          applyPdfRenameAndOverride(targetPdf, { title: cleanTitle });
          const { text: cardText, keyboard } = buildPdfControlCard(targetPdf);
          await sendTelegramMessage(
            chatId,
            `<b>✨ PDF Name Updated to: "${cleanTitle}"!</b>\n\n` + cardText,
            keyboard,
            messageId
          );
          return;
        }

        const parsed = parseTelegramChannelCaption(text, targetPdf.telegramMessageId);
        botState.defaultCourse = parsed.courseId;
        botState.defaultSubject = parsed.subjectId;
        botState.defaultTopic = parsed.topicId;
        saveRuntimeConfig(botState);

        applyPdfRenameAndOverride(targetPdf, {
          courseId: parsed.courseId,
          subjectId: parsed.subjectId,
          topicId: parsed.topicId,
          title: parsed.title,
        });
        const { text: cardText, keyboard } = buildPdfControlCard(targetPdf);
        await sendTelegramMessage(
          chatId,
          `<b>✨ Auto-Detected &amp; PDF Updated Successfully!</b>\n\n` + cardText,
          keyboard,
          messageId
        );
        return;
      }
    }

    // Otherwise target a Video
    const targetMsgId =
      replyMsgId ||
      pendingEditVidId ||
      lastUploadedVideoMessageId ||
      syncedLecturesQueue[syncedLecturesQueue.length - 1]?.telegramMessageId;

    const targetLecture = targetMsgId
      ? syncedLecturesQueue.find((l) => l.telegramMessageId === targetMsgId)
      : undefined;

    if (targetLecture && !hasExplicitMetadataFields(text)) {
      const cleanTitle = sanitizeMetadataValue(text, 'title');
      applyVideoRenameAndOverride(targetLecture, { title: cleanTitle });
      pendingEditVideoByChat.delete(String(chatId));
      const { text: cardText, keyboard } = buildVideoControlCard(targetLecture);
      await sendTelegramMessage(
        chatId,
        `<b>✨ Video Name Updated to: "${cleanTitle}"!</b>\n\n` + cardText,
        keyboard,
        messageId
      );
      return;
    }

    const parsed = parseTelegramChannelCaption(
      text,
      targetLecture?.telegramMessageId || messageId,
      targetLecture?.duration || '15:00'
    );

    botState.defaultCourse = parsed.courseId;
    botState.defaultSubject = parsed.subjectId;
    botState.defaultTopic = parsed.topicId;
    saveRuntimeConfig(botState);
    pendingEditVideoByChat.delete(String(chatId));

    if (targetLecture) {
      applyVideoRenameAndOverride(targetLecture, {
        courseId: parsed.courseId,
        subjectId: parsed.subjectId,
        topicId: parsed.topicId,
        title: parsed.title,
      });
      targetLecture.description = parsed.description;
      targetLecture.noteContentMarkdown = parsed.noteMarkdown;
      saveSyncedLecturesToDisk();

      const { text: cardText, keyboard } = buildVideoControlCard(targetLecture);
      await sendTelegramMessage(
        chatId,
        `<b>✨ Auto-Detected &amp; Video Updated Successfully!</b>\n\n` + cardText,
        keyboard,
        messageId
      );
    } else {
      const { text: panelText, keyboard } = buildAdminPanelMessage();
      await sendTelegramMessage(
        chatId,
        `<b>🎯 Default Course/Subject/Topic Set Ho Gaya!</b>\nAb aap jo bhi video ya PDF bhejenge vo sidha <b>${parsed.courseId} › ${parsed.subjectId} › ${parsed.topicId}</b> me jayegi.\n\n` +
          panelText,
        keyboard
      );
    }
    return;
  }

  if (msg.chat?.type === 'private' && text) {
    const { text: panelText, keyboard } = buildAdminPanelMessage();
    await sendTelegramMessage(chatId, panelText, keyboard);
  }
}

let pollingOffset = 0;
let pollingTimer: NodeJS.Timeout | null = null;
let isPollingInFlight = false;

const pollStats = { okPolls: 0, updates: 0, errors: 0, conflicts409: 0, lastError: '', lastErrorAt: '' };
async function startTelegramPolling(token: string) {
  if (!clusterIsLeader()) return; // multi-node: only the leader polls Telegram
  if (!telegramEnabled() || process.env.TELEGRAM_POLLING_MODE !== 'polling' || !token || token === 'YOUR_TELEGRAM_BOT_TOKEN') return;

  if (pollingTimer) {
    clearTimeout(pollingTimer);
    pollingTimer = null;
  }

  botState.botToken = token.trim();

  try {
    const meRes = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getMe`);
    const meData = await meRes.json();
    if (!meData?.ok) {
      botState.isPollingActive = false;
      botState.lastError = meData?.description || 'Invalid Bot Token';
      return;
    }

    botState.botUsername = meData.result.username;
    botState.botFirstName = meData.result.first_name;
    botState.lastError = null;
    saveRuntimeConfig(botState);

    // A webhook or second poller is an operator decision; never delete or replace it from startup.
    botState.isPollingActive = true;
    console.log(`✅ Bot @${botState.botUsername} polling started!`);

    // v2: no old cloud-state / channel re-sync loops; the indexed catalog is the only source.

    const pollTick = async () => {
      if (!botState.botToken || isPollingInFlight) return;
      isPollingInFlight = true;
      try {
        const url = `${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/getUpdates?offset=${pollingOffset}&timeout=15&allowed_updates=${encodeURIComponent(
          JSON.stringify([
            'message',
            'channel_post',
            'edited_channel_post',
            'edited_message',
            'callback_query',
            'my_chat_member',
          ])
        )}`;
        const res = await fetch(url);
        const data = await res.json();
        if (!data?.ok) {
          pollStats.errors++;
          if (data?.error_code === 409) pollStats.conflicts409++;
          pollStats.lastError = String(data?.description || 'error').slice(0, 160);
          pollStats.lastErrorAt = new Date().toISOString();
        } else pollStats.okPolls++;
        if (data?.ok && Array.isArray(data.result)) {
          for (const upd of data.result) {
            pollingOffset = Math.max(pollingOffset, upd.update_id + 1);
            pollStats.updates++;
            botState.lastUpdateAt = new Date().toISOString();
            await pp2HandleUpdate(upd);
          }
        }
      } catch (err) {
        botState.lastError = err instanceof Error ? err.message : String(err);
      } finally {
        isPollingInFlight = false;
        if (botState.botToken && clusterIsLeader()) {
          pollingTimer = setTimeout(pollTick, 1000);
        }
      }
    };

    pollTick();
  } catch (err) {
    botState.isPollingActive = false;
    botState.lastError = err instanceof Error ? err.message : String(err);
  }
}

/**
 * Helper to find a lecture by opaqueId or legacy id without exposing internal IDs
 */
function findLectureByOpaqueOrId(idParam: string): SyncedTelegramLecture | undefined {
  return pp2Lecture(idParam); // v2: only the indexed catalog (random ids) is streamable
  return syncedLecturesQueue.find(
    (l) =>
      l.opaqueId === idParam ||
      l.id === idParam ||
      makeOpaqueVideoId(l.telegramMessageId) === idParam ||
      makeLegacySeedVideoId(l.telegramMessageId) === idParam
  );
}

function findPdfByOpaqueOrId(idParam: string): SyncedTelegramPdf | undefined {
  return pp2Lecture(idParam); // v2
  return syncedPdfsQueue.find(
    (p) =>
      p.opaqueId === idParam ||
      p.id === idParam ||
      makeOpaquePdfId(p.telegramMessageId) === idParam
  );
}

/**
 * Build Public Zero-Leak Catalog Payload
 * Strips all Telegram IDs, file hashes, channel IDs, bot tokens, and internal descriptions!
 */
function buildSanitizedPublicCatalog() {
  const bannersObj: Record<string, string> = {};
  for (const [k, v] of courseBannersMap.entries()) {
    bannersObj[k] = v;
  }

  const pv = ppPublicView();
  const visLectures = syncedLecturesQueue
    .filter((l) => pv.visV.has(l.telegramMessageId))
    .sort((a, b) => (pv.orderV.get(a.telegramMessageId) || 0) - (pv.orderV.get(b.telegramMessageId) || 0));
  const visPdfs = syncedPdfsQueue
    .filter((d) => pv.visP.has(d.telegramMessageId))
    .sort((a, b) => (pv.orderP.get(a.telegramMessageId) || 0) - (pv.orderP.get(b.telegramMessageId) || 0));
  const sanitizedLectures = visLectures.map((l, idx) => {
    const opaqueId = l.opaqueId || makeOpaqueVideoId(l.telegramMessageId);
    return {
      id: opaqueId,
      st: issueStreamTicket(opaqueId),
      courseId: l.courseId,
      subjectId: l.subjectId,
      topicId: l.topicId,
      title: l.title,
      duration: l.duration,
      durationSeconds: l.durationSeconds,
      orderIndex: idx + 1,
    };
  });

  const sanitizedPdfs = siteConfig.pdfEnabled
    ? visPdfs.map((p, idx) => {
        const opaqueId = p.opaqueId || makeOpaquePdfId(p.telegramMessageId);
        return {
          id: opaqueId,
          courseId: p.courseId,
          subjectId: p.subjectId,
          topicId: p.topicId,
          title: p.title,
          orderIndex: idx + 1,
        };
      })
    : [];

  return {
    ok: true,
    syncedLectures: sanitizedLectures,
    syncedPdfs: sanitizedPdfs,
    courseBanners: bannersObj,
    tree: pv.tree,
    siteConfig: {
      appName: siteConfig.appName,
      logoText: siteConfig.logoText,
      logoUrl: siteConfig.logoUrl,
      accentColor: siteConfig.accentColor,
      pdfEnabled: Boolean(siteConfig.pdfEnabled),
      forceJoinEnabled: Boolean(siteConfig.forceJoinEnabled),
      forceJoinChannelUrl: siteConfig.forceJoinChannelUrl,
      forceJoinChannelName: siteConfig.forceJoinChannelName,
      forceJoinMessage: siteConfig.forceJoinMessage,
      announcementEnabled: Boolean(siteConfig.announcementEnabled),
      announcementText: siteConfig.announcementText,
      maintenanceMode: Boolean(siteConfig.maintenanceMode),
      maintenanceMessage: siteConfig.maintenanceMessage,
      watermarkText: siteConfig.watermarkText,
      allowSpeedControl: Boolean(siteConfig.allowSpeedControl),
      customCourses: siteConfig.customCourses || [],
    },
  };
}

export const app = express();
// Gate: when GATE_SECRET is set, every request must carry the shared header (the Cloudflare Worker in front of
// the cluster adds it). Direct hits on the node address get a plain 404 so the backend stays invisible.
// Unset = old behavior.
const GATE_SECRET = (process.env.GATE_SECRET || '').trim();
const PEER_TOKEN = (process.env.SECRETS_KEY || process.env.ADMIN_SESSION_SECRET)
  ? crypto.createHmac('sha256', String(process.env.SECRETS_KEY || process.env.ADMIN_SESSION_SECRET)).update('rb-peer-v1').digest('hex') : '';
if (GATE_SECRET) {
  app.use((req, res, next) => {
    const h = String(req.headers['x-rb-gate'] || '');
    const a = Buffer.from(h), b = Buffer.from(GATE_SECRET);
    if (a.length === b.length && crypto.timingSafeEqual(a, b)) return next();
    // Node-to-node calls (probes, admin-write proxy) carry a token derived from the cluster-shared key, so peers
    // with a different GATE_SECRET (own edge worker / own value) still reach each other.
    const pt = Buffer.from(String(req.headers['x-rb-peer'] || '')), pe = Buffer.from(PEER_TOKEN);
    if (req.path.startsWith('/api/bot/v2/')) return next(); // bot-facing API: the handler checks x-bot-key
    if (req.method === 'GET' && req.path === '/api/tgdl/conf') return next(); // standalone download-bot service; the handler checks the shared secret header
    if (req.method === 'POST' && req.path === '/api/tgdl/hook') return next(); // Telegram cannot send the gate header; the handler checks Telegram's secret header
    if (req.method === 'GET' && (req.path === '/api/live' || req.path === '/api/live/state')) return next(); // EventSource cannot set the gate header; both routes are read-only and take no secrets
    if (PEER_TOKEN && pt.length === pe.length && crypto.timingSafeEqual(pt, pe)) return next();
    // Download node: the browser opens the signed download URL directly (no edge worker adds the gate header), so
    // ticketed stream GETs pass; handleProtectedVideoStream still validates the signed ?st= ticket itself.
    if (process.env.PP_DOWNLOAD_NODE === '1' && (req.method === 'GET' || req.method === 'HEAD' || req.method === 'OPTIONS') && /^\/api\/media\/stream\/[^/]+$/.test(req.path) && (req.method === 'OPTIONS' || typeof req.query.st === 'string')) return next();
    res.status(404).type('text/plain').send('not found');
  });
}
// server-side API timing (setup-key health shows p50/p95 per group, last 400 calls each)
const apiMs: Record<string, number[]> = {};
app.use((req, res, next) => {
  const p = req.path || '';
  let g = '';
  if (p.startsWith('/api/v2/th/')) g = 'thumb';
  else if (p.startsWith('/api/v2/u/')) g = 'track';
  else if (p.startsWith('/api/v2/')) g = 'v2:' + (p.split('/')[3] || '');
  else if (p.startsWith('/api/admin/')) g = 'admin:' + p.slice(11).split('?')[0].slice(0, 30);
  if (!g) return next();
  const t0 = process.hrtime.bigint();
  res.on('finish', () => {
    const ms = Number(process.hrtime.bigint() - t0) / 1e6;
    const a = (apiMs[g] ||= []);
    a.push(ms);
    if (a.length > 400) a.shift();
  });
  next();
});
app.disable('x-powered-by');
app.use(express.json({ limit: '1mb', verify: (req:any,_res,raw) => {
  if (/^\/api\/v3\/reader-events\/[A-Za-z0-9_-]{16}(?:\?|$)/.test(String(req.url || ''))) req.rojgarRelayRaw = raw;
}}));
app.use(compression({ threshold: 768, filter: (req,res) => {
  const t = String(res.getHeader('Content-Type') || '');
  return !req.headers.range && /^(application\/(json|javascript)|text\/(html|css|javascript))\b/i.test(t);
}}));
app.set('trust proxy', true);

// Security headers + CORS for the Vercel front end (pdhaipath.vercel.app) if it is pointed here.
const PP_ADMIN_ORIGINS_EARLY = new Set(
  String(process.env.ADMIN_ORIGINS || '')
    .split(/[ ,]+/)
    .filter(Boolean)
);
const CORS_ORIGINS = new Set(
  String(process.env.CORS_ORIGINS || '')
    .split(/[ ,]+/)
    .filter(Boolean)
);
app.use((req, res, next) => {
  res.on('finish', () => { if (res.statusCode >= 500) { try { ppanCountError(); } catch {} } });
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=()');
  const origin = String(req.headers.origin || '');
  const isAdminApi = req.path.startsWith('/api/admin/');
  const allowAdmin = isAdminApi && PP_ADMIN_ORIGINS_EARLY.has(origin);
  if (isAdminApi && origin && !allowAdmin) {
    // admin API: only the admin site (and the main site) may call it from a browser
    if (req.method === 'OPTIONS') return res.status(403).end();
  }
  if (allowAdmin || (req.path.startsWith('/api/') && !isAdminApi && (CORS_ORIGINS.has(origin) || PP_ADMIN_ORIGINS_EARLY.has(origin)))) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Vary', 'Origin');
    res.setHeader('Access-Control-Allow-Headers', isAdminApi ? 'Content-Type, Authorization' : 'Content-Type, X-PP-Shield, Range');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Max-Age', isAdminApi ? '600' : '86400'); // phones skip the extra pre-flight round trip
    res.setHeader('Access-Control-Expose-Headers', 'Content-Range, Content-Length, Accept-Ranges');
    if (req.method === 'OPTIONS') return res.status(204).end();
  }
  next();
});

// ===== v2: retire the old public/bot-admin routes (they exposed the old catalog + site config) =====
const PP2_BLOCKED = [/^\/api\/catalog/, /^\/api\/telegram\//, /^\/api\/admin\/(tree|op|delete-telegram)$/, /^\/api\/stream\/video\//, /^\/api\/media\/asset\//];
app.use((req, res, next) => {
  if (PP2_BLOCKED.some((r) => r.test(req.path))) return res.status(404).json({ ok: false, error: 'Not found' });
  if (req.path === '/api/health' && !setupKeyOk(req)) {
    res.setHeader('Cache-Control', 'no-store');
    return res.json({ ok: true });
  }
  next();
});
// ===== Per-IP rate limits on the public API + streams (Nov 1 2026) =====
// Behind the tab.bot proxy the client address arrives in a forwarding header; ppClientIp picks it.
const PP_RL = {
  mint: Number(process.env.PP_RL_MINT || 300), // stream-link mints + renews per minute (shared carrier/Wi-Fi IPs: 30 tripped for whole networks)
  api: Number(process.env.PP_RL_API || 600), // list / search / item / prewarm per minute
  thumb: Number(process.env.PP_RL_THUMB || 1500), // thumbnails per minute
  streamReq: Number(process.env.PP_RL_STREAM_REQ || 6000), // byte-range requests per minute (seeking is cheap)
  streams: Number(process.env.PP_RL_STREAMS || 12), // different videos/PDFs streaming at the same time
};
function ppClientIp(req: express.Request): string {
  const h = req.headers as Record<string, any>;
  const direct = h['cf-connecting-ip'] || h['true-client-ip'] || h['fly-client-ip'];
  if (direct) return String(direct).split(',')[0].trim();
  const xff = String(h['x-forwarded-for'] || '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  const hops = Math.max(1, Number(process.env.PP_XFF_HOPS || 1));
  if (xff.length) return xff[Math.max(0, xff.length - hops)];
  if (h['x-real-ip']) return String(h['x-real-ip']).trim();
  return String(req.socket?.remoteAddress || 'x');
}
const ppRlWin = new Map<string, { t0: number; n: number }>();
function ppRlHit(key: string, limit: number): number {
  // fixed 60 s window; returns seconds to wait (0 = allowed)
  const now = Date.now();
  let w = ppRlWin.get(key);
  if (!w || now - w.t0 >= 60_000) {
    w = { t0: now, n: 0 };
    ppRlWin.set(key, w);
  }
  w.n += 1;
  return w.n > limit ? Math.max(1, Math.ceil((w.t0 + 60_000 - now) / 1000)) : 0;
}
const ppActiveStreams = new Map<string, Map<string, { open: number; seen: number }>>(); // ip → id → state
function ppStreamGate(ip: string, id: string): boolean {
  const now = Date.now();
  let m = ppActiveStreams.get(ip);
  if (!m) {
    m = new Map();
    ppActiveStreams.set(ip, m);
  }
  for (const [k, v] of m) if (v.open <= 0 && now - v.seen > 45_000) m.delete(k);
  if (!m.has(id) && m.size >= PP_RL.streams) {
    // the oldest idle one makes room (a user who switched lectures)
    let oldest = '';
    let oldestSeen = Infinity;
    for (const [k, v] of m) if (v.open <= 0 && v.seen < oldestSeen) ((oldest = k), (oldestSeen = v.seen));
    if (!oldest || now - oldestSeen < 3_000) return false;
    m.delete(oldest);
  }
  return true;
}
setInterval(() => {
  const now = Date.now();
  for (const [k, w] of ppRlWin) if (now - w.t0 > 120_000) ppRlWin.delete(k);
  for (const [ip, m] of ppActiveStreams) {
    for (const [k, v] of m) if (v.open <= 0 && now - v.seen > 120_000) m.delete(k);
    if (!m.size) ppActiveStreams.delete(ip);
  }
}, 60_000).unref?.();
function pp429(res: express.Response, wait: number) {
  res.setHeader('Retry-After', String(wait));
  res.setHeader('Cache-Control', 'no-store');
  return res.status(429).json({ ok: false, error: 'Bahut zyada requests — thodi der baad try karein' });
}
app.use((req, res, next) => {
  const p = req.path;
  if (!p.startsWith('/api/') || req.method === 'OPTIONS' || (req.headers['x-setup-key'] && setupKeyOk(req))) return next();
  if (p.startsWith('/api/admin') || p.startsWith('/api/_') || p === '/api/health' || p === '/api/tgdl/hook' || p.startsWith('/api/bot/v2/') || p === '/api/live' || p === '/api/live/state') return next();
  const ip = ppClientIp(req);
  let wait = 0;
  const sm = p.match(/^\/api\/media\/(stream|fstream|pdf-stream)\/([^/]+)/);
  if (p === '/api/media/session' || p === '/api/media/session/renew') wait = ppRlHit('m|' + ip, PP_RL.mint);
  else if (p.startsWith('/api/v2/u/')) wait = ppRlHit('u|' + ip, Number(process.env.PP_RL_TRACK || 600));
  else if (p.startsWith('/api/v2/th/')) wait = ppRlHit('t|' + ip, PP_RL.thumb);
  else if (sm) {
    wait = ppRlHit('s|' + ip, PP_RL.streamReq);
    if (!wait) {
      const id = sm[2];
      if (!ppStreamGate(ip, id)) wait = 30;
      else {
        const m = ppActiveStreams.get(ip)!;
        const st = m.get(id) || { open: 0, seen: 0 };
        st.open += 1;
        st.seen = Date.now();
        m.set(id, st);
        let done = false;
        const fin = () => {
          if (done) return;
          done = true;
          st.open -= 1;
          st.seen = Date.now();
        };
        res.on('finish', fin);
        res.on('close', fin);
      }
    }
  } else wait = ppRlHit('a|' + ip, PP_RL.api);
  if (wait) return pp429(res, wait);
  next();
});
app.get('/api/_ipdbg', (req, res) => {
  if (!setupKeyOk(req)) return res.status(404).end();
  const h = req.headers as Record<string, any>;
  const pick: Record<string, any> = {};
  for (const k of Object.keys(h)) if (/forward|ip|client|via|cf-|real/i.test(k)) pick[k] = h[k];
  res.json({ ok: true, chosen: ppClientIp(req), reqIp: req.ip, remote: req.socket?.remoteAddress, headers: pick });
});


// ---- multi-node cluster (off unless DATABASE_URL is set) ----
const CLUSTER_URL = String(process.env.DATABASE_URL || '').trim();
let clusterRef: ReturnType<typeof createCluster> | null = null;
function clusterIsLeader(): boolean { return CLUSTER_URL ? Boolean(clusterRef?.isLeader()) : true; }
if (CLUSTER_URL) {
  // Replicas answer reads (site, API, streaming). Anything that writes or talks to Telegram goes to the leader.
  app.use((req, res, next) => {
    if (clusterIsLeader() || ['GET', 'HEAD', 'OPTIONS'].includes(req.method)) return next();
    const p = req.path;
    if (p === '/api/admin/login' || p === '/api/admin/logout') return next();
    if (p.startsWith('/api/admin') || p.startsWith('/api/_') || p.startsWith('/api/telegram') || p.startsWith('/api/bot/v2/')) {
      // Failover: proxy the write to the node holding the lease, so admin actions keep working from any front
      // domain. Tries the known leader first, then every other node that reports leader=1 (the lease can move
      // between sync slots), and forces one sync when no leader is known yet.
      const self = String(process.env.NODE_URL || '').replace(/\/+$/, '');
      const candidates = () => {
        const out: string[] = [];
        const add = (u: any) => { const x = String(u || '').replace(/\/+$/, ''); if (x && x !== self && !out.includes(x)) out.push(x); };
        add(clusterRef?.leaderUrl());
        for (const n of (clusterRef?.nodes() || [])) if (n.leader) add(n.url);
        return out;
      };
      const headers: Record<string, string> = {};
      for (const h of ['content-type', 'cookie', 'authorization', 'x-setup-key', 'x-pp-shield', 'x-admin-token', 'x-bot-key', 'x-admin-hub']) { // hub-v15: x-admin-hub must survive the proxy or a scoped write silently runs as MAIN
        const v = req.headers[h]; if (typeof v === 'string') headers[h] = v;
      }
      if (GATE_SECRET) headers['x-rb-gate'] = GATE_SECRET;
      if (PEER_TOKEN) headers['x-rb-peer'] = PEER_TOKEN;
      const bodyOut = req.method !== 'GET' && req.method !== 'HEAD' && req.body !== undefined
        ? (typeof req.body === 'string' ? req.body : JSON.stringify(req.body ?? {})) : undefined;
      (async () => {
        let list = candidates();
        if (!list.length) { try { await Promise.race([clusterRef?.tick(), new Promise((r) => setTimeout(r, 4000))]); } catch { /* ignore */ } list = candidates(); }
        let why = list.length ? 'leader_unreachable' : (clusterIsLeader() ? 'leader' : 'no_leader_url');
        const tried: string[] = [];
        for (const leaderUrl of list) {
          tried.push(leaderUrl);
          const ac = new AbortController(); const tm = setTimeout(() => ac.abort(), 12000);
          try {
            const r = await fetch(leaderUrl + req.originalUrl, { method: req.method, headers, redirect: 'manual', signal: ac.signal, body: bodyOut });
            clearTimeout(tm);
            const buf = Buffer.from(await r.arrayBuffer());
            if (r.status === 503 && buf.toString('utf8', 0, 300).includes('read_replica')) { why = 'leader_is_replica'; continue; } // that node lost the lease: try the next
            // hub-v15: read-your-writes — pull the fresh snapshot now, or the next read from this replica shows pre-write data
            if (r.status < 500) { try { await Promise.race([clusterRef?.tick(), new Promise((r2) => setTimeout(r2, 4000))]); } catch { /* best effort */ } }
            const ct = r.headers.get('content-type'); if (ct) res.setHeader('Content-Type', ct);
            res.setHeader('X-Proxied-To-Leader', '1');
            return res.status(r.status).send(buf);
          } catch (e: any) { clearTimeout(tm); why = 'leader_unreachable'; console.warn('[proxy] leader', leaderUrl, 'failed:', String(e?.message || e).slice(0, 100)); }
        }
        console.warn('[proxy] admin write not forwarded:', why, 'tried', tried.join(',') || '-', 'self', self || '-');
        res.setHeader('Retry-After', '5');
        res.status(503).json({ ok: false, error: 'read_replica', reason: why, leader: tried[0] || '', tried });
      })();
      return;
    }
    next();
  });
  app.get('/api/cluster/nodes', (_req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Cache-Control', 'public, max-age=10');
    const ns = (clusterRef?.nodes() || []).filter((n) => n.healthy).map((n) => ({ id: n.id, url: n.url, leader: n.leader, role: n.role }));
    res.json({ ok: true, nodes: ns, leader: clusterRef?.leaderUrl() || '' });
  });
}
// Live node health. Never touches the shared DB, so a router can probe it often.
// Video cache: used / limit, hit rate and the most played cached videos (admin only).
app.get('/api/admin/cache', (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  res.setHeader('Cache-Control', 'no-store');
  const st = ppDisk.stats();
  res.json({ ok: true, ...st, hitRate: st.hits + st.misses ? Math.round((st.hits / (st.hits + st.misses)) * 1000) / 10 : null, top: ppDisk.top(20),
    env: { PP_DISK_CACHE_MB: process.env.PP_DISK_CACHE_MB || null, PP_DISK_RESERVE_MB: process.env.PP_DISK_RESERVE_MB || null, PP_POP_HALFLIFE_H: process.env.PP_POP_HALFLIFE_H || null } });
});
egressInit(dataPath('egress.json'));
function nodeSelfInfo() {
  const bx: any = boxFacts(DATA_DIR);
  const leader = clusterIsLeader();
  const kinds = String(process.env.NODE_KIND || '').split(/[,\s]+/).map((x) => x.toLowerCase()).filter((x) => ['gateway', 'leader', 'video', 'backend'].includes(x));
  // what this node runs: backend (API + catalog), video (streams), leader (Telegram polling + catalog writes); NODE_KIND adds/overrides (e.g. gateway)
  const roles = kinds.length ? [...new Set([...kinds, ...(leader ? ['leader'] : [])])] : ['backend', 'video', ...(leader ? ['leader'] : [])];
  const cpus = os.cpus().length || 1;
  return {
    ok: true, cluster: Boolean(CLUSTER_URL), node: process.env.NODE_ID || os.hostname(), leader, roles, region: String(process.env.NODE_REGION || ''), label: String(process.env.NODE_LABEL || ''), build: BUILD,
    uptimeS: Math.round((Date.now() - STARTED_AT) / 1000), streamsActive: bx.streamsActive, maxStreams: bx.maxStreams, load: bx.load, cpus,
    cpuPct: Array.isArray(bx.load) ? Math.min(100, Math.round((Number(bx.load[0]) / cpus) * 100)) : null,
    rssMb: bx.rssMb, memLimitMb: bx.memLimitMb, memTotalMb: bx.memTotalMb, rssShedMb: bx.rssShedMb, memFreeMb: bx.memFreeMb, shed: bx.shed, mtproto: Boolean(mtprotoClient && (mtprotoClient as any).connected),
    streamSecretShared: Boolean(process.env.SECRETS_KEY || process.env.ADMIN_SESSION_SECRET), sessionSecretShared: Boolean(process.env.ADMIN_SESSION_SECRET), // streamSecretShared = derived from the cluster-shared key
    cache: { usedMb: ppDisk.stats().usedMb, limitMb: ppDisk.stats().limitMb },
    egress: egressSummary(),
    at: Date.now(),
  };
}
app.get('/api/cluster/self', (_req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Cache-Control', 'no-store');
  res.json({ ...nodeSelfInfo(), sync: clusterRef ? clusterRef.status() : null });
});
// Admin "Servers" tab: every node of the cluster table with live status. Peers are asked for their own /api/cluster/self
// (2.5 s limit, in parallel); if one does not answer we show what it last wrote to the shared table and mark it stale.
app.get('/api/admin/servers', async (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  res.setHeader('Cache-Control', 'no-store');
  const self = nodeSelfInfo();
  const selfId = clusterRef?.status()?.nodeId || self.node;
  const reg = clusterRef?.nodes() || [];
  const t = Date.now();
  const caps: Record<string, number> = await dlStoreRef?.getAll?.().catch(() => ({})) || {};
  const rows = await Promise.all(reg.map(async (n) => {
    const isSelf = n.id === selfId;
    let live: any = isSelf ? { ...self } : null, liveOk = isSelf, err = '';
    if (!isSelf && n.url) {
      const p = await probeNode(n.url, 2000, GATE_SECRET || undefined, PEER_TOKEN || undefined); // gated peers reject header-less probes
      if (p.ok) { live = p.info; liveOk = true; } else err = p.err || 'unreachable';
    }
    const info: any = live || n.info || {};
    return {
      id: n.id, url: n.url, self: isSelf, leader: Boolean(liveOk ? info.leader : n.leader), registryRole: n.role,
      roles: Array.isArray(info.roles) ? info.roles : [n.leader ? 'leader' : 'replica'], region: info.region || '', label: info.label || '',
      status: liveOk ? 'online' : n.healthy ? 'degraded' : 'offline', registryHealthy: n.healthy, lastSeenS: liveOk ? 0 : n.ageS, probe: liveOk ? 'live' : (err || 'registry only'),
      build: info.build || '', uptimeS: info.uptimeS ?? null, cpuPct: info.cpuPct ?? null, load: info.load || null, cpus: info.cpus ?? null,
      rssMb: info.rssMb ?? null, memLimitMb: info.memLimitMb ?? info.memTotalMb ?? null, cache: info.cache || null,
      egress: info.egress || null, capMonthGb: caps['cap:' + n.id] ?? null,
      streams: info.streamsActive ?? info.streams ?? null, maxStreams: info.maxStreams ?? null, shed: info.shed || null, mtproto: info.mtproto ?? null,
    };
  }));
  if (!rows.length) rows.push({ id: String(selfId), url: String(process.env.NODE_URL || ''), self: true, leader: self.leader, registryRole: 'single', roles: self.roles, region: self.region, label: self.label,
    status: 'online', registryHealthy: true, lastSeenS: 0, probe: 'live', build: self.build, uptimeS: self.uptimeS, cpuPct: self.cpuPct, load: self.load, cpus: self.cpus, rssMb: self.rssMb,
    memLimitMb: self.memLimitMb ?? self.memTotalMb, cache: self.cache, streams: self.streamsActive, maxStreams: self.maxStreams, shed: self.shed, mtproto: self.mtproto } as any);
  rows.sort((a, b) => Number(b.leader) - Number(a.leader) || String(a.id).localeCompare(String(b.id)));
  res.json({ ok: true, egressTargetGb: caps['egress_target_gb'] ?? 250, cluster: Boolean(CLUSTER_URL), at: t, leader: clusterRef?.leaderUrl() || '', sync: clusterRef ? clusterRef.status() : null,
    summary: { total: rows.length, online: rows.filter((r) => r.status === 'online').length, offline: rows.filter((r) => r.status === 'offline').length, streams: rows.reduce((a, r) => a + Number(r.streams || 0), 0) }, nodes: rows });
});

// Admin: drop registry rows not seen for 24h+ (never this node). Dead entries re-register on their next start.
app.post('/api/admin/servers/prune', async (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  if (!CLUSTER_URL) return res.json({ ok: true, removed: 0 });
  try {
    const c = await pgConnector(CLUSTER_URL)();
    try {
      const r = await c.query('DELETE FROM cl_nodes WHERE seen_ms < $1 AND id <> $2', [Date.now() - 24 * 3600_000, NODE_ID]);
      res.json({ ok: true, removed: r.rowCount || 0 });
    } finally { try { await c.end(); } catch {} }
  } catch (e: any) { res.status(500).json({ ok: false, error: e?.message || 'err' }); }
});

// Stable id of THIS node; userbot sessions are pinned to it (a gramJS session is single-connection).
const NODE_ID = process.env.NODE_ID || `${os.hostname()}-${crypto.createHash('sha1').update(DATA_DIR + (process.env.NODE_URL || '')).digest('hex').slice(0, 6)}`;

pp2Init(
  {
    app,
    isLeader: clusterIsLeader,
    nodeId: () => NODE_ID,
    dataPath,
    token: () => botState.botToken,
    apiRoot: TELEGRAM_LOCAL_API_ROOT,
    storageChat: () => toFullChannelId(botState.channelId),
    ownerIds: getConfiguredOwnerIds,
    requireAdmin: (req: any, res: any) => ppRequireAdmin(req, res),
    getMtproto: () => getMtprotoClient(),
    adminUrl: process.env.ADMIN_URL || '',
    telegramEnabled: telegramEnabled(),
    cacheMetrics: ppanInvalidateCatalog,
    requireOwner: ppRequireOwner,
    sim: () => null,
    botUsername: () => String(botState.botUsername || ''),
  },
  (req: any) => setupKeyOk(req)
);
// Download quota accounts (name-only login; cluster-shared so it works from every node).
let dlSqliteConn: any = null;
const dlConnect: () => Promise<any> = CLUSTER_URL
  ? (pgConnector(CLUSTER_URL) as any)
  : async () => {
      if (!dlSqliteConn) { const { DatabaseSync } = await import('node:sqlite'); dlSqliteConn = sqliteConn(new DatabaseSync(dataPath('cluster.db'))); }
      return dlSqliteConn;
    };
const dlPublicBase = () => String(process.env.PP_DOWNLOAD_URL || readSecrets().PP_DOWNLOAD_URL || '').replace(/\/+$/, '');
const dlStoreRef = ppdlInit({
  app,
  connect: dlConnect,
  requireAdmin: (req: any, res: any) => ppRequireAdmin(req, res),
  shieldOk: (req: any) => req.headers['x-pp-shield'] === 'pp-web-v3',
  mediaExists: (id: string) => Boolean(findLectureByOpaqueOrId(id)),
  issueDownloadUrl: (id: string, uid?: string) => `${dlPublicBase()}/api/media/stream/${id}?st=${issueStreamTicket(id)}&dl=1${uid && /^[A-Za-z0-9_-]{20,40}$/.test(uid) ? '&u=' + uid : ''}`,
  log: (...a: any[]) => console.log(...a),
});
// Global admin: one-click bonus points for every registered (non-blocked) user. Permanent earned points, audited.
app.post('/api/admin/dl/bonus-all', async (req: any, res: any) => {
  if (!ppRequireAdmin(req, res)) return;
  try {
    const r = await (dlStoreRef as any).bonusAll(Number(req.body?.points) || 5);
    ppLog('bonus-all', true, `+${r.points} to ${r.users} users by ${(req as any).ppAdmin?.name || 'admin'}`);
    res.json({ ok: true, ...r });
  } catch (e) { res.status(500).json({ ok: false, error: 'server' }); }
});

// watch-time earning: heartbeat seconds are batched in memory per device and flushed to the shared DB once a minute
{
  const pend = new Map<string, number>();
  ppanOnWatch((uid, s) => { if (/^[A-Za-z0-9_-]{20,40}$/.test(uid)) { if (pend.size > 20000 && !pend.has(uid)) return; pend.set(uid, (pend.get(uid) || 0) + s); } });
  setInterval(() => {
    const batch = [...pend.entries()]; pend.clear();
    void (async () => { for (const [u, s] of batch) { try { await (dlStoreRef as any).earnWatch(u, s); } catch {} } })();
  }, 20_000).unref();
}
// ---- live updates (SSE + polling fallback): catalog nudges + the signed-in user's points ----
const ppLive = createLive({ meBatch: (u) => (dlStoreRef as any).meBatch(u), max: Number(process.env.PP_LIVE_MAX) || 400, log: (...a: any[]) => console.warn(...a) });
pp2OnChange(() => ppLive.notifyCat());
(dlStoreRef as any).setUserHook((u: string) => ppLive.pokeUser(u));
const liveUid = (req: any) => { const u = String(req.query?.u || ''); return /^[A-Za-z0-9_-]{20,40}$/.test(u) ? u : ''; };
app.get('/api/live', (req: any, res: any) => {
  if (!ppLive.sse(req, res, liveUid(req))) { res.status(503).setHeader('Retry-After', '10'); res.json({ ok: false, error: 'busy' }); }
});
app.get('/api/live/state', async (req: any, res: any) => {
  res.setHeader('Cache-Control', 'no-store');
  res.json({ ok: true, ...(await ppLive.state(liveUid(req))) });
});
// ---- "Download with Telegram" (@rojgarpro_download_bot): website makes a one-time token, bot delivers via copyMessage ----
const tgdlToken = () => String(process.env.PP_TGDL_BOT_TOKEN || '').trim();
const tgdlBotName = () => String(process.env.PP_TGDL_BOT_USERNAME || 'rojgarpro_download_bot').replace(/^@/, '');
const tgdlSecret = () => crypto.createHmac('sha256', tgdlToken() || 'x').update('tgdl-hook-v1').digest('hex').slice(0, 48);
const tgdlTokens = createTgTokens(dlConnect);
const tgdlBot = createTgDlBot({
  token: tgdlToken,
  store: dlStoreRef as any,
  tokens: tgdlTokens,
  media: (id: string) => { const l: any = findLectureByOpaqueOrId(id); return l?.telegramMessageId && l?.telegramChatId ? { title: String(l.title || 'Video'), chatId: String(l.telegramChatId), msgId: Number(l.telegramMessageId) } : null; },
  gate: () => pp2Gate(),
  siteUrl: () => String(process.env.PP_SITE_URL || '').replace(/\/+$/, ''),
  siteName: () => pp2SiteName(),
  log: (...a: any[]) => console.warn(...a),
});
app.post('/api/tgdl/hook', (req: any, res: any) => {
  if (!tgdlToken()) return res.status(404).end();
  const h = Buffer.from(String(req.headers['x-telegram-bot-api-secret-token'] || '')), w = Buffer.from(tgdlSecret());
  if (h.length !== w.length || !crypto.timingSafeEqual(h, w)) return res.status(403).end();
  res.status(200).json({ ok: true }); // answer fast; Telegram retries on slow replies
  void tgdlBot.handle(req.body);
});
// Config + media lookup for a standalone tgdl service (tgdl-main.ts). Same secret as the Telegram webhook header (derived from the bot token).
app.get('/api/tgdl/conf', (req: any, res: any) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!tgdlToken()) return res.status(404).end();
  const h = Buffer.from(String(req.headers['x-tgdl-secret'] || '')), w = Buffer.from(tgdlSecret());
  if (h.length !== w.length || !crypto.timingSafeEqual(h, w)) return res.status(403).end();
  const out: any = { ok: true, siteName: pp2SiteName(), siteUrl: String(process.env.PP_SITE_URL || '').replace(/\/+$/, ''), gate: pp2Gate() };
  const mid = String(req.query?.media || '');
  if (mid) { const l: any = findLectureByOpaqueOrId(mid); out.media = l?.telegramMessageId && l?.telegramChatId ? { title: String(l.title || 'Video'), chatId: String(l.telegramChatId), msgId: Number(l.telegramMessageId) } : null; }
  res.json(out);
});
app.post('/api/dl/tg-start', async (req: any, res: any) => {
  res.setHeader('Cache-Control', 'no-store');
  if (req.headers['x-pp-shield'] !== 'pp-web-v3') return res.status(403).json({ ok: false, error: 'forbidden' });
  const uid = String(req.body?.u || ''), media = String(req.body?.mediaId || '');
  if (!tgdlToken()) return res.status(503).json({ ok: false, error: 'tg_off' });
  if (!/^[A-Za-z0-9_-]{20,40}$/.test(uid) || !media || !findLectureByOpaqueOrId(media)) return res.status(400).json({ ok: false, error: 'bad_request' });
  try {
    const me: any = await (dlStoreRef as any).me(uid);
    if (!me.registered) return res.status(403).json({ ok: false, error: 'need_register' });
    if (me.blocked) return res.status(403).json({ ok: false, error: 'blocked' });
    if (me.left <= 0) return res.status(403).json({ ok: false, error: 'no_credits', left: 0 });
    const token = await tgdlTokens.create(uid, me.name, media); // a credit is taken only when the bot actually delivers
    res.json({ ok: true, link: `https://t.me/${tgdlBotName()}?start=${token}`, bot: tgdlBotName(), left: me.left });
  } catch (e: any) { console.warn('[tgdl] tg-start failed:', String(e?.message || e).slice(0, 160)); res.status(500).json({ ok: false, error: 'server' }); }
});
app.post('/api/admin/tgdl/setup', async (req: any, res: any) => {
  if (!ppRequireAdmin(req, res)) return;
  if (!tgdlToken()) return res.status(400).json({ ok: false, error: 'PP_TGDL_BOT_TOKEN not set on this node' });
  const base = String(req.body?.base || process.env.PP_TGDL_WEBHOOK_BASE || dlPublicBase()).replace(/\/+$/, '');
  if (!/^https:\/\//.test(base)) return res.status(400).json({ ok: false, error: 'need an https base (PP_TGDL_WEBHOOK_BASE)' });
  const r = await tgdlBot.api('setWebhook', { url: base + '/api/tgdl/hook', secret_token: tgdlSecret(), allowed_updates: ['message', 'callback_query'], drop_pending_updates: true, max_connections: 20 });
  res.json({ ok: Boolean(r?.ok), description: r?.description || '', url: base + '/api/tgdl/hook' });
});
app.get('/api/admin/tgdl/status', async (req: any, res: any) => {
  if (!ppRequireAdmin(req, res)) return;
  if (!tgdlToken()) return res.json({ ok: false, error: 'PP_TGDL_BOT_TOKEN not set on this node' });
  const me = await tgdlBot.api('getMe', {}); const wh = await tgdlBot.api('getWebhookInfo', {});
  const chats = new Map<string, number>();
  for (const id of pp2NewestVideoIds(400)) { const l: any = findLectureByOpaqueOrId(id); if (l?.telegramChatId) chats.set(String(l.telegramChatId), (chats.get(String(l.telegramChatId)) || 0) + 1); }
  const access: any[] = [];
  for (const [chat, n] of [...chats].slice(0, 10)) {
    const r = await tgdlBot.api('getChat', { chat_id: chat });
    access.push({ chat, sampleVideos: n, botCanSee: Boolean(r?.ok), title: r?.result?.title || '', err: r?.ok ? '' : String(r?.description || '').slice(0, 80) });
  }
  res.json({ ok: Boolean(me?.ok), bot: me?.result?.username || '', webhook: { url: wh?.result?.url || '', pending: wh?.result?.pending_update_count, lastError: wh?.result?.last_error_message || '' }, sourceChats: access });
});

ppanInit(
  {
    app,
    dataPath,
    setupKeyOk: (req: any) => setupKeyOk(req),
    clientIp: (req: any) => ppClientIp(req),
    legacyHash: () => String(process.env.ADMIN_PASSWORD_HASH || readSecrets().ADMIN_PASSWORD_HASH || ''),
    sessionSecret: () => String(process.env.ADMIN_SESSION_SECRET || readSecrets().ADMIN_SESSION_SECRET || ''),
    legacyVerify: (tok: string) => ppVerifyToken(tok),
    adminSso: (req: any) => {
      // hub-v16 SSO: password login सिर्फ़ MAIN admin host पर; cookie Domain = वही main host → उसके subdomain hub admins खुलते हैं।
      if (!pp2AdminConfigured()) return { allow: true };
      const host = String(req.headers.host || '').toLowerCase().split(':')[0];
      if (pp2AdminHostScope(host) !== '') return { allow: false };
      const proto = String(req.headers['x-forwarded-proto'] || (req as any).protocol || '');
      return { allow: true, domain: '.' + host, secure: proto === 'https' };
    },
    originOk: (req: any) => ppAdminOriginOk(req),
    sendTg: async (chatId: string, text: string) => {
      if (!telegramEnabled()) return false;
      const r = await tgApi('sendMessage', { chat_id: chatId, text, disable_web_page_preview: true, link_preview_options: { is_disabled: true } });
      return Boolean(r && r.ok);
    },
    health: () => {
      const bx: any = boxFacts(DATA_DIR);
      return {
        build: BUILD, uptimeS: Math.round((Date.now() - STARTED_AT) / 1000), polling: botState.isPollingActive, lastUpdateAt: botState.lastUpdateAt,
        mtproto: Boolean(mtprotoClient && (mtprotoClient as any).connected), rssMb: bx.rssMb, memTotalMb: bx.memTotalMb, memFreeMb: bx.memFreeMb,
        diskFreeGb: bx.diskFreeGb, diskTotalGb: bx.diskTotalGb, load: bx.load, streamsActive: bx.streamsActive, streamsPeak: bx.streamsPeak, maxStreams: bx.maxStreams,
        shed: bx.shed, diskCache: ppDisk.stats(),
      };
    },
    adminUrl: process.env.ADMIN_URL || '',
    liveStreams: () => Number((boxFacts(DATA_DIR) as any).streamsActive || 0),
    // hub-v19: admin auth material replicated through the cluster snapshot (pp2 kv 'admKeys'). Writes are
    // leader-only — a stale replica must never clobber the leader's map; tick() pushes it out right away.
    admKeys: () => { try { return pp2AdmKeysGet(); } catch { return null; } },
    admKeyPush: (id: number, rec: any) => {
      try {
        if (!CLUSTER_URL || clusterIsLeader()) {
          pp2AdmKeyPut(id, rec);
          try { void clusterRef?.tick(); } catch { /* ignore */ }
        }
      } catch (e) { console.error('[admkeys]', e); }
    },
  },
  express,
  (req: any, res: any) => ppRequireAdmin(req, res)
);

if (CLUSTER_URL) {
  const role = (['leader', 'replica'].includes(String(process.env.NODE_ROLE)) ? String(process.env.NODE_ROLE) : 'auto') as 'auto' | 'leader' | 'replica';
  const nodeId = NODE_ID;
  clusterRef = createCluster({
    connect: pgConnector(CLUSTER_URL), nodeId, role,
    publicUrl: String(process.env.NODE_URL || '').replace(/\/+$/, ''),
    syncMs: Math.max(1, Number(process.env.CLUSTER_SYNC_MIN || 2)) * 60_000,
    snapshot: {
      version: pp2Mutations,
      dump: () => dumpDb(pp2Db()),
      apply: (blob, meta) => { applyDb(pp2Db(), blob); pp2AfterApply(meta); },
      freshMs: pp2FreshMs,
      appliedKey: pp2AppliedKey,
      hasData: pp2HasData,
      flush: pp2FlushMut,
    },
    health: () => { const i = nodeSelfInfo(); return { build: BUILD, leaseGuard: 1, streams: Number(i.streamsActive || 0), mtproto: i.mtproto, roles: i.roles, region: i.region, label: i.label, cpuPct: i.cpuPct, load: i.load, cpus: i.cpus, rssMb: i.rssMb, memLimitMb: i.memLimitMb, cache: i.cache, maxStreams: i.maxStreams, uptimeS: i.uptimeS, leader: i.leader }; },
    onLeader: (isL) => {
      if (isL) {
        if (botState.botToken) void startTelegramPolling(botState.botToken);
        try { ppanAdmKeysSync(); } catch { /* ignore */ } // hub-v19.1: boot backfill runs pre-lease and is dropped; redo it now
      }
      else { if (pollingTimer) { clearTimeout(pollingTimer); pollingTimer = null; } botState.isPollingActive = false; }
      // Leadership decides which userbot sessions this node may connect (unpinned = leader only): re-evaluate and
      // connect/disconnect accordingly, so two nodes never share one gramJS session.
      void pp2RefreshUserbots().catch(() => null);
    },
  });
  void clusterRef.start();
  for (const sig of ['SIGTERM', 'SIGINT'] as const) process.once(sig, () => { void clusterRef?.stop().finally(() => process.exit(0)); });
}

function setupKeyOk(req: express.Request): boolean {
  let want = '';
  try {
    want = String(JSON.parse(fs.readFileSync(path.join(process.cwd(), 'setup.json'), 'utf-8')).setupKeySha256 || '');
  } catch {
    return false;
  }
  const got = crypto.createHash('sha256').update(String(req.headers['x-setup-key'] || '')).digest('hex');
  return Boolean(want) && want.length === got.length && crypto.timingSafeEqual(Buffer.from(want), Buffer.from(got));
}

// Recent server log (setup key only; bot tokens redacted).
app.get('/api/_logs', (req, res) => {
  if (!setupKeyOk(req)) return res.status(404).end();
  try {
    const p = dataPath('server.log');
    const st = fs.statSync(p);
    const n = Math.min(st.size, Number(req.query.bytes) || 20000);
    const fd = fs.openSync(p, 'r');
    const buf = Buffer.alloc(n);
    fs.readSync(fd, buf, 0, n, st.size - n);
    fs.closeSync(fd);
    res.type('text/plain').send(buf.toString('utf-8').replace(/\d{8,10}:[A-Za-z0-9_-]{30,}/g, '<redacted>'));
  } catch (e: any) {
    res.status(500).send(String(e?.message || e));
  }
});

// Setup-key test hook for ➕ Add Channel: runs a simulated update; Telegram sends to chat 1 and owner DMs are captured.
app.post('/api/_sim', async (req, res) => {
  if (!setupKeyOk(req)) return res.status(404).end();
  const b = req.body || {};
  const cap: any[] = [];
  try {
    if (b.action === 'state') return res.json({ ok: true, linked: linkStore.channels, copies: linkStore.copies, seen: seenChannels });
    if (b.action === 'seen_forget') {
      delete seenChannels[toFullChannelId(b.id)];
      saveSeenChannels();
      return res.json({ ok: true });
    }
    if (b.action === 'unlink') {
      // test cleanup: remove a linked channel, its copies (storage posts + site items + overrides) and the course it added
      const id = toFullChannelId(b.id);
      const link = linkStore.channels[id];
      const copied = Object.entries(linkStore.copies).filter(([k]) => k.startsWith(id + ':'));
      const deleted: number[] = [];
      for (const [k, newId] of copied) {
        if (b.deleteCopies) {
          if (await deleteTelegramMessage(botState.channelId, Number(newId))) deleted.push(Number(newId));
        }
        syncedLecturesQueue = syncedLecturesQueue.filter((l) => l.telegramMessageId !== Number(newId));
        syncedPdfsQueue = syncedPdfsQueue.filter((p) => p.telegramMessageId !== Number(newId));
        videoOverridesMap.delete(Number(newId));
        pdfOverridesMap.delete(Number(newId));
        mtprotoMediaCache.delete(Number(newId));
        delete linkStore.copies[k];
      }
      if (link && b.removeCourse) {
        siteConfig.customCourses = siteConfig.customCourses.filter((c) => c.name !== link.course);
        saveSiteConfig(siteConfig);
      }
      delete linkStore.channels[id];
      saveLinkStore();
      saveVideoOverrides();
      savePdfOverrides();
      saveSyncedLecturesToDisk();
      saveSyncedPdfsToDisk();
      await pushCloudStateToTelegram();
      return res.json({ ok: true, removedCopies: copied.length, deletedPosts: deleted });
    }
    simCapture = cap;
    addChanTestOpts = { allowStorage: Boolean(b.allowStorage), onlyIds: Array.isArray(b.onlyIds) ? b.onlyIds.map(Number) : undefined };
    const owner = Number(primaryOwnerId());
    if (b.action === 'pm') {
      const m = { message_id: 77, ...(b.message || {}), chat: { id: 1, type: 'private' }, from: { id: b.from_id || owner } };
      await handleTelegramUpdate({ update_id: 1, message: m });
    } else if (b.action === 'callback') {
      await handleTelegramUpdate({
        update_id: 1,
        callback_query: { id: 'sim', data: b.data, from: { id: b.from_id || owner }, message: { chat: { id: 1, type: 'private' }, message_id: 901 } },
      });
    } else if (b.action === 'mcm') {
      await handleTelegramUpdate({
        update_id: 1,
        my_chat_member: {
          chat: { id: Number(toFullChannelId(b.id)), title: b.title || 'sim', type: 'channel' },
          from: { id: b.from_id || owner, first_name: b.from_name || '' },
          new_chat_member: { status: b.status || 'administrator' },
        },
      });
    } else if (b.action === 'linked_post') {
      // test only: run the linked-channel new-post path directly (lets the storage channel stand in as a source)
      await handleLinkedChannelPost({ chat: { id: Number(toFullChannelId(b.id)), type: 'channel' }, message_id: Number(b.msg), video: {}, caption: b.caption || '' });
    } else if (b.action === 'channel_post') {
      await handleTelegramUpdate({ update_id: 1, channel_post: { ...(b.post || {}), chat: { id: Number(toFullChannelId(b.id)), type: 'channel', title: b.title || 'sim' } } });
    }
    res.json({ ok: true, telegram: cap });
  } catch (e: any) {
    res.status(500).json({ ok: false, error: String(e?.stack || e), telegram: cap });
  } finally {
    simCapture = null;
    addChanTestOpts = {};
  }
});

// lean build: keep per-lecture lookup maps bounded however many lectures exist (3,500+)
setInterval(() => {
  const MAXM = Number(process.env.PP_MTMEDIA_MAX) || 1500;
  while (mtprotoMediaCache.size > MAXM) { const k = mtprotoMediaCache.keys().next().value; if (k === undefined) break; mtprotoMediaCache.delete(k); }
  while (prewarmedMessagesSet.size > 3000) { const k = prewarmedMessagesSet.values().next().value; if (k === undefined) break; prewarmedMessagesSet.delete(k); }
}, 60_000).unref?.();
function apiMsStats() {
  const out: any = {};
  for (const [g, a] of Object.entries(apiMs)) {
    const s = [...a].sort((x, y) => x - y);
    out[g] = { n: s.length, p50: Math.round(s[Math.floor(s.length * 0.5)] * 10) / 10, p95: Math.round(s[Math.min(s.length - 1, Math.floor(s.length * 0.95))] * 10) / 10 };
  }
  return out;
}
// Health (no secrets).
const STARTED_AT = Date.now();
let PP_BOOT_MS: number | null = null;
const fragIndexBytes = new Map<number, number>();
function ppMemBreak() {
  const ab = (it: Iterable<Buffer>) => {
    const seen = new Set<ArrayBufferLike>();
    let len = 0, under = 0, n = 0;
    for (const b of it) {
      if (!b) continue;
      n++; len += b.length;
      if (!seen.has(b.buffer)) { seen.add(b.buffer); under += b.buffer.byteLength; }
    }
    return { n, mb: Math.round(len / 104857.6) / 10, underMb: Math.round(under / 104857.6) / 10 };
  };
  let fragMb = 0;
  for (const v of fragIndexBytes.values()) fragMb += v;
  const mu = process.memoryUsage();
  return {
    rss: Math.round(mu.rss / 1048576), heapLimit: Math.round(require('v8').getHeapStatistics().heap_size_limit / 1048576), arena: process.env.MALLOC_ARENA_MAX || '', heapUsed: Math.round(mu.heapUsed / 1048576), heapTotal: Math.round(mu.heapTotal / 1048576),
    external: Math.round(mu.external / 1048576), arrayBuffers: Math.round(((mu as any).arrayBuffers || 0) / 1048576),
    ramChunks: ab(ramVideoChunkCache.values()), pinned: ab(pinnedHeadTailChunks.values()),
    fullVideo: ab([...ramFullVideoBufferCache.values()].map((x) => x.buf)), pdf: ab(ramPdfBufferCache.values()),
    fragIndex: { n: fragIndexCache.size, mb: Math.round(fragMb / 104857.6) / 10 },
    mtMedia: mtprotoMediaCache.size, inflightChunks: inFlightChunkPromises.size, prewarmed: prewarmedMessagesSet.size,
    pp2: pp2MemStats(),
  };
}
// ---- memory janitor: when nobody is streaming/downloading, give RAM back every ~30s (caches rebuild on demand);
// under real pressure (RSS > PP_TRIM_RSS_PCT of the container, default 80) trim even while busy, keeping only in-flight work.
let ppGc: (() => void) | null = null;
try { v8.setFlagsFromString('--expose-gc'); ppGc = vm.runInNewContext('gc'); } catch { ppGc = (globalThis as any).gc || null; }
let ppIdleSince = Date.now(), ppLastTrimRss = 0;
function ppTrimCaches(hard: boolean) {
  ramVideoChunkCache.clear(); ramFullVideoBufferCache.clear(); ramPdfBufferCache.clear(); localVideoHeaderCache.clear();
  mtprotoMediaCache.clear(); fragIndexCache.clear(); fragIndexBytes.clear(); prewarmedMessagesSet.clear(); tsSniffMemo.clear(); resolvedBotFileUrlCache.clear();
  if (hard) pinnedHeadTailChunks.clear();
  try { pp2Trim(); } catch { /* ignore */ }
  try { ppGc?.(); } catch { /* ignore */ }
}
setInterval(() => {
  const busy = LOAD.streamsActive > 0 || ppDlActive > 0;
  if (busy) ppIdleSince = Date.now();
  const rss = process.memoryUsage().rss, cap = effectiveMemBytes();
  const pressure = rss > cap * (Math.min(95, Math.max(50, Number(process.env.PP_TRIM_RSS_PCT) || 80)) / 100);
  const idle = !busy && Date.now() - ppIdleSince > 45_000;
  if (!idle && !pressure) return;
  if (idle && !pressure && Math.abs(rss - ppLastTrimRss) < 8 * 1048576 && ppLastTrimRss) return; // nothing new to give back
  const before = Math.round(rss / 1048576);
  ppTrimCaches(pressure && busy ? false : true);
  const after = Math.round(process.memoryUsage().rss / 1048576); ppLastTrimRss = process.memoryUsage().rss;
  if (before - after >= 3 || pressure) console.log(`[mem] ${pressure ? 'pressure' : 'idle'} trim: rss ${before} -> ${after} MB (limit ${Math.round(cap / 1048576)} MB)`);
}, 30_000).unref?.();
// ---- heap watchdog: a gramJS reconnect storm can grow the heap until the process is OOM-killed while the container
// still looks "running". Level 1 (heap > 65% of V8 limit): drop the MTProto client + caches. Level 2 (> 80%, or still
// > 65% after 2 heals): exit so the host restarts us. On by default for download nodes; PP_HEAP_WATCHDOG=0/1 overrides.
const ppHeapWatch = process.env.PP_HEAP_WATCHDOG ? process.env.PP_HEAP_WATCHDOG === '1' : process.env.PP_DOWNLOAD_NODE === '1';
let ppHeapHeals = 0;
function ppHeapStats() { const hs = v8.getHeapStatistics(); return { heapMb: Math.round(hs.used_heap_size / 1048576), heapLimitMb: Math.round(hs.heap_size_limit / 1048576) }; }
if (ppHeapWatch) {
  setInterval(() => {
    const { heapMb, heapLimitMb } = ppHeapStats(); const frac = heapMb / Math.max(1, heapLimitMb);
    if (frac > 0.8 || (frac > 0.65 && ppHeapHeals >= 2)) {
      console.error(`[heapguard] heap ${heapMb}/${heapLimitMb} MB (heals ${ppHeapHeals}); exiting so the host restarts the process`);
      setTimeout(() => process.exit(1), 200);
    } else if (frac > 0.65) {
      ppHeapHeals++;
      console.warn(`[heapguard] heap ${heapMb}/${heapLimitMb} MB: dropping the MTProto client and caches (heal ${ppHeapHeals})`);
      try { lastMtprotoHealAt = 0; healMtprotoAfterTimeout('heap high'); } catch { /* ignore */ }
      try { mtprotoMediaCache.clear(); ramFullVideoBufferCache.clear?.(); fragIndexCache.clear?.(); } catch { /* ignore */ }
      try { ppGc?.(); } catch { /* ignore */ }
    } else if (frac < 0.5) ppHeapHeals = 0;
  }, 10_000).unref?.();
}
app.get('/api/health', (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const sec = readSecrets();
  res.json({
    box: boxFacts(DATA_DIR),
    diskCache: ppDisk.stats(),
    storageGate: ppTgGate.stats(),
    ramChunkMax: RAM_CHUNK_CACHE_MAX,
    pinnedMax: PINNED_MAX,
    fragIndexMax: FRAG_INDEX_MAX,
    fragIndexes: fragIndexCache.size,
    mem: ppMemBreak(),
    mtprotoState: { connected: Boolean(mtprotoClient && (mtprotoClient as any).connected), fails: ppMtFails, lastErr: ppMtLastErr, heals: ppMtHeals, retryInS: Math.max(0, Math.round((userbotStreamRetryAt - Date.now()) / 1000)) },
    heap: { ...ppHeapStats(), watchdog: ppHeapWatch, heals: ppHeapHeals },
    apiMs: apiMsStats(),
    bootMs: PP_BOOT_MS,
    ok: true,
    build: BUILD,
    bot: botState.botUsername ? '@' + botState.botUsername : null,
    polling: botState.isPollingActive,
    pollError: botState.lastError,
    poll: typeof pollStats !== 'undefined' ? pollStats : null,
    lastUpdateAt: botState.lastUpdateAt,
    mtproto: Boolean(mtprotoClient && (mtprotoClient as any).connected),
    apiConfigured: Boolean(DEFAULT_API_ID && DEFAULT_API_HASH),
    ownerOnly: process.env.TELEGRAM_OWNER_ONLY === '1',
    ownerCount: getConfiguredOwnerIds().size,
    channelSet: Boolean(botState.channelId),
    cloudStatePinned: Boolean(pinnedCloudMsgId),
    videos: syncedLecturesQueue.length,
    pdfs: syncedPdfsQueue.length,
    ramChunks: ramVideoChunkCache.size,
    pinnedChunks: pinnedHeadTailChunks.size,
    ramFullVideos: ramFullVideoBufferCache.size,
    rssMb: Math.round(process.memoryUsage().rss / 1048576),
    uptimeS: Math.round((Date.now() - STARTED_AT) / 1000),
    secretsSet: SECRET_ENV_KEYS.filter((k) => Boolean(sec[k])),
  });
});

// Secret setup (values never in code/logs). Auth: X-Setup-Key whose sha256 is in setup.json.
// Writes DATA_DIR/secrets.json, then restarts the process (the start loop brings it back).
app.post('/api/_setup', async (req, res) => {
  if (!setupKeyOk(req)) {
    await new Promise((r) => setTimeout(r, 1500));
    return res.status(401).json({ ok: false });
  }
  const body = req.body || {};
  const sec = readSecrets();
  const changed: string[] = [];
  for (const k of SECRET_ENV_KEYS) {
    if (k in body) {
      const v = String(body[k] ?? '').trim();
      if (v) sec[k] = v;
      else delete sec[k];
      changed.push(k);
    }
  }

  writeSecrets(sec);
  res.json({ ok: true, changed, restarting: Boolean(body.restart), set: SECRET_ENV_KEYS.filter((k) => Boolean(sec[k])) });
  if (body.restart) setTimeout(() => process.exit(0), 300);
});

// Normalize Vercel Serverless request paths so /catalog and /api/catalog both match Express routes
app.use((req, _res, next) => {
  if (
    process.env.VERCEL &&
    !req.url.startsWith('/api/') &&
    req.url !== '/api'
  ) {
    req.url = `/api${req.url.startsWith('/') ? '' : '/'}${req.url}`;
  }
  next();
});

if (telegramEnabled() && process.env.TELEGRAM_POLLING_MODE === 'polling' && botState.botToken && !process.env.VERCEL) {
  startTelegramPolling(botState.botToken);
}

// 0. Opaque Asset Proxy (for Course Banners & Website Logo — hides origin completely)
app.get('/api/media/asset/:opaqueAssetId', async (req, res) => {
  const opaqueId = String(req.params.opaqueAssetId || '');
  const fileId = opaqueAssetToFileId.get(opaqueId);
  if (!fileId) {
    return res.status(404).end();
  }
  const resolved = await resolveTelegramFileUrl(fileId);
  if (!resolved || !resolved.url) {
    return res.status(404).end();
  }
  try {
    const upstream = await fetch(resolved.url);
    res.setHeader('Content-Type', upstream.headers.get('content-type') || 'image/jpeg');
    res.setHeader('Cache-Control', 'public, max-age=86400');
    if (upstream.body) {
      Readable.fromWeb(upstream.body as any).pipe(res);
    } else {
      res.end();
    }
  } catch {
    res.status(500).end();
  }
});

// 1. Pre-warm Video Endpoint (called automatically when user opens a Topic!)
app.post('/api/media/prewarm/:opaqueId', async (req, res) => {
  const paramId = String(req.params.opaqueId || '');
  const syncedItem = findLectureByOpaqueOrId(paramId);
  if (syncedItem?.telegramMessageId && !overloaded('stream')) ppWarmLecture(syncedItem).catch(() => {});
  res.json({ ok: true });
});

// Every minute: warm (on disk) the newest lectures that are not warm yet, so a viewer almost never
// meets a cold lecture. Disk-backed, so each lecture costs one storage read ever (~10 MB).
let ppBgWarmBusy = false;
setInterval(async () => {
  if (process.env.PP_BG_WARM === '0' || process.env.PP_LOW_CPU === '1' || process.env.PP_DOWNLOAD_NODE === '1') return; // weak nodes: no background warming
  if (ppBgWarmBusy || overloaded('stream') || ppTgGate.active > 4) return;
  ppBgWarmBusy = true;
  try {
    let n = 0;
    for (const id of pp2NewestVideoIds(Number(process.env.PP_WARM_KEEP) || 300)) {
      const lec: any = findLectureByOpaqueOrId(id);
      if (!lec?.telegramMessageId) continue;
      if (ppDisk.has(ppDiskKey(Number(lec.telegramMessageId), lec.telegramChatId, 0))) continue;
      await withTimeout(ppWarmLecture(lec), 60000, 'bg warm').catch(() => null);
      if (++n >= 6 || overloaded('stream') || ppTgGate.active > 4) break;
    }
  } finally {
    ppBgWarmBusy = false;
  }
}, 60_000).unref?.();

/** Warm one lecture on the server: first window + tail index in RAM/disk, and the fast-start index. */
const ppWarming = new Map<number, Promise<void>>();
function ppWarmLecture(lec: any): Promise<void> {
  const msgId = Number(lec?.telegramMessageId || 0);
  if (!msgId) return Promise.resolve();
  const running = ppWarming.get(msgId);
  if (running) return running;
  const p = (async () => {
    try {
      await prewarmVideoChunks(msgId, lec.telegramChatId);
      if (lec.fileSize && lec.fileSize <= 20 * 1024 * 1024) return;
      const mt = await withTimeout(resolveMtprotoMedia(msgId, lec.telegramChatId || botState.channelId), 15000, 'warm resolve').catch(() => null);
      if (mt) await withTimeout(warmFragIndexToDisk(msgId, lec.docId, mt), 30000, 'warm index').catch(() => null);
    } finally {
      setTimeout(() => ppWarming.delete(msgId), 30_000);
    }
  })();
  ppWarming.set(msgId, p);
  return p;
}

// Legacy prewarm route alias
app.post('/api/stream/prewarm/:lectureId', async (req, res) => {
  const paramId = String(req.params.lectureId || '');
  const syncedItem = findLectureByOpaqueOrId(paramId);
  if (syncedItem?.telegramMessageId) {
    prewarmVideoChunks(syncedItem.telegramMessageId, syncedItem.telegramChatId).catch(
      () => {}
    );
  }
  res.json({ ok: true });
});

// 2. Issue Short-Lived JS Stream Session Ticket (Requires Custom JS Header X-PP-Shield)
app.post('/api/media/session', (req, res) => {
  const shieldHeader = req.headers['x-pp-shield'];
  if (shieldHeader !== 'pp-web-v3') {
    return res.status(403).json({ ok: false, error: 'Forbidden' });
  }
  const busyWhy = overloaded('stream');
  if (busyWhy) return sendBusy(res, busyWhy);
  const { mediaId = '' } = req.body || {};
  if (!mediaId) {
    return res.status(400).json({ ok: false, error: 'Invalid mediaId' });
  }
  const testTtl = Number((req.body || {}).ttl || 0);
  const ticket =
    testTtl > 0 && setupKeyOk(req) ? issueStreamTicket(String(mediaId), testTtl) : issueStreamTicket(String(mediaId));
  res.setHeader('Cache-Control', 'no-store');
  res.json({
    ok: true,
    st: ticket,
  });
});

// 2b. Keep a playing lecture's link alive (same URL, no reload). Dead tickets get ok:false → the player mints a new one.
app.post('/api/media/session/renew', (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (req.headers['x-pp-shield'] !== 'pp-web-v3') return res.status(403).json({ ok: false, error: 'Forbidden' });
  const { mediaId = '', st = '' } = req.body || {};
  if (!mediaId || !st) return res.status(400).json({ ok: false, error: 'Invalid request' });
  const until = renewStreamTicket(String(mediaId), String(st));
  if (!until) return res.json({ ok: false });
  res.json({ ok: true, until });
});

// Helper to serve byte-range directly from a RAM Buffer in <0.1ms
function serveVideoBufferRange(
  req: express.Request,
  res: express.Response,
  fullBuf: Buffer,
  mimeType = 'video/mp4'
) {
  const totalSize = fullBuf.length;
  const rangeHeader = req.headers.range;

  res.setHeader('Content-Type', mimeType);
  res.setHeader('Accept-Ranges', 'bytes');
  res.setHeader('Cache-Control', 'private, max-age=3600');

  if (!rangeHeader) {
    res.status(200);
    res.setHeader('Content-Length', String(totalSize));
    res.end(fullBuf);
    return;
  }

  const parts = rangeHeader.replace(/bytes=/, '').split('-');
  const start = Math.max(0, parseInt(parts[0], 10) || 0);
  const end = parts[1]
    ? Math.min(parseInt(parts[1], 10), totalSize - 1)
    : totalSize - 1;

  if (start >= totalSize || start > end) {
    res.status(416);
    res.setHeader('Content-Range', `bytes */${totalSize}`);
    res.end();
    return;
  }

  const slice = fullBuf.subarray(start, end + 1);
  res.status(206);
  res.setHeader('Content-Range', `bytes ${start}-${end}/${totalSize}`);
  res.setHeader('Content-Length', String(slice.length));
  res.end(slice);
}


// ==== MPEG-TS sources under an mp4 name (2026-11-12) ====
// Some lectures were uploaded as .mp4 but their bytes are MPEG-TS. Chrome cannot play MPEG-TS in <video>,
// the player errored and showed "Server busy". Such a source is remuxed once (stream copy, no re-encode) into
// DATA_DIR/remux/<messageId>.mp4 and served from that file with byte ranges. The original Telegram file is untouched.
const remuxJobs = new Map<number, Promise<string | null>>();
const tsSniffMemo = new Map<number, boolean>();
let ffmpegAvailMemo: boolean | null = null;
const PP_FFMPEG_BIN = path.join(os.homedir(), '.pp-bin', 'ffmpeg');
function ppFfmpegAvailable(): boolean {
  if (ffmpegAvailMemo === null) {
    try {
      // the deploy carries a compressed static ffmpeg (bin/ffmpeg.xz); unpack it once into the home dir
      const xzSrc = path.join(__dirname, 'bin', 'ffmpeg.xz');
      if (!fs.existsSync(PP_FFMPEG_BIN) && fs.existsSync(xzSrc)) {
        fs.mkdirSync(path.dirname(PP_FFMPEG_BIN), { recursive: true });
        const u = spawnSync(
          'sh',
          ['-c', 'xz -dc "$1" > "$2.tmp" && chmod 755 "$2.tmp" && mv "$2.tmp" "$2"', 'sh', xzSrc, PP_FFMPEG_BIN],
          { timeout: 180000 }
        );
        if (u.status !== 0) console.error('[remux] could not unpack ffmpeg', String(u.stderr).slice(0, 300));
      }
      ffmpegAvailMemo = fs.existsSync(PP_FFMPEG_BIN) && spawnSync(PP_FFMPEG_BIN, ['-version'], { timeout: 5000 }).status === 0;
    } catch {
      ffmpegAvailMemo = false;
    }
  }
  return ffmpegAvailMemo;
}
async function ppIsMpegTs(messageId: number, mtMedia: any): Promise<boolean> {
  const memo = tsSniffMemo.get(messageId);
  if (memo !== undefined) return memo;
  const head = await fetchMtprotoAlignedChunk(messageId, 0, mtMedia).catch(() => null);
  if (!head || head.length < 377) return false;
  const ts = head[0] === 0x47 && head[188] === 0x47 && head[376] === 0x47;
  tsSniffMemo.set(messageId, ts);
  return ts;
}
function ppRemuxPath(messageId: number): string {
  return path.join(DATA_DIR, 'remux', `${messageId}.mp4`);
}
function getRemuxedMp4(messageId: number, mtMedia: any): Promise<string | null> {
  const out = ppRemuxPath(messageId);
  try {
    if (fs.statSync(out).size > 0) return Promise.resolve(out);
  } catch {
    // not remuxed yet
  }
  const running = remuxJobs.get(messageId);
  if (running) return running;
  const job = runRemuxJob(messageId, mtMedia, out, 'copy')
    .then((r) => r ?? runRemuxJob(messageId, mtMedia, out, 'aac')) // some audio tracks need a re-encode to be muxed
    .finally(() => remuxJobs.delete(messageId));
  remuxJobs.set(messageId, job);
  return job;
}
let remuxSwept = false;
async function runRemuxJob(messageId: number, mtMedia: any, out: string, audio: 'copy' | 'aac'): Promise<string | null> {
  const tmp = `${out}.part`;
  try {
    fs.mkdirSync(path.dirname(out), { recursive: true });
    if (!remuxSwept) {
      // a restart leaves half-written files behind; this is the first job of this process, so none is in use
      remuxSwept = true;
      for (const f of fs.readdirSync(path.dirname(out))) {
        if (f.endsWith('.part')) { try { fs.unlinkSync(path.join(path.dirname(out), f)); } catch { /* none */ } }
      }
    }
    if (!ppFfmpegAvailable()) {
      console.error('[remux] ffmpeg not available on this host');
      return null;
    }
    const sfs = fs.statfsSync(path.dirname(out));
    const freeBytes = Number(sfs.bavail) * Number(sfs.bsize);
    const size = Number(mtMedia.size || 0);
    if (freeBytes < size * 2 + 1024 * 1024 * 1024) {
      console.error(`[remux] not enough free disk for message ${messageId}`);
      return null;
    }
    try { fs.unlinkSync(tmp); } catch { /* none */ }
    const ff = spawn(
      PP_FFMPEG_BIN,
      ['-hide_banner', '-loglevel', 'error', '-nostdin', '-y', '-fflags', '+genpts', '-f', 'mpegts', '-i', 'pipe:0',
        '-map', '0:v:0', '-map', '0:a?', '-c:v', 'copy', ...(audio === 'copy' ? ['-c:a', 'copy'] : ['-c:a', 'aac', '-b:a', '160k']), '-movflags', '+faststart', '-f', 'mp4', tmp],
      { stdio: ['pipe', 'ignore', 'pipe'] }
    );
    let errTxt = '';
    ff.stderr.on('data', (d) => { if (errTxt.length < 2000) errTxt += String(d); });
    ff.stdin.on('error', () => { /* ffmpeg exited early; handled by close */ });
    let ffDead = false;
    const closed = new Promise<number | null>((resolve) => {
      ff.on('error', () => resolve(null));
      ff.on('close', (code) => resolve(code));
    });
    closed.then(() => { ffDead = true; });
    const killTimer = setTimeout(() => ff.kill('SIGKILL'), 15 * 60 * 1000);
    const offsets: number[] = [];
    for (let o = 0; o < size; o += CHUNK_SIZE) offsets.push(o);
    const pend = new Map<number, Promise<Buffer | null>>();
    const ensure = (i: number) => {
      for (let k = i; k < Math.min(offsets.length, i + 6); k++) {
        const o = offsets[k];
        if (!pend.has(o)) pend.set(o, fetchMtprotoAlignedChunk(messageId, o, mtMedia).catch(() => null));
      }
    };
    let failed = false;
    for (let i = 0; i < offsets.length && !ffDead; i++) {
      ensure(i);
      const buf = await pend.get(offsets[i])!;
      pend.delete(offsets[i]);
      if (!buf) { failed = true; break; }
      if (!ff.stdin.write(buf)) {
        await Promise.race([new Promise<void>((r) => ff.stdin.once('drain', () => r())), closed]);
      }
    }
    if (failed || ffDead) {
      ff.kill('SIGKILL');
    } else {
      ff.stdin.end();
    }
    const code = await closed;
    clearTimeout(killTimer);
    if (!failed && code === 0 && fs.statSync(tmp).size > 0) {
      fs.renameSync(tmp, out);
      console.log(`[remux] message ${messageId} ready (${size} bytes source)`);
      return out;
    }
    console.error(`[remux] message ${messageId} failed (chunk ${failed ? 'missing' : 'ok'}, ffmpeg ${code}): ${errTxt.slice(0, 500)}`);
    try { fs.unlinkSync(tmp); } catch { /* none */ }
    return null;
  } catch (err) {
    console.error('[remux] error', messageId, err);
    try { fs.unlinkSync(tmp); } catch { /* none */ }
    return null;
  }
}
/** Content-Disposition that never throws on non-Latin1 titles: ASCII fallback plus RFC 5987 filename*. */
function ppContentDisposition(name?: string): string {
  if (!name) return 'inline; filename="stream.mp4"';
  const clean = String(name).replace(/[\u0000-\u001f\u007f"\\\/]/g, '').trim() || 'video.mp4';
  const ascii = clean.replace(/[^\x20-\x7e]/g, '_').replace(/_{2,}/g, '_') || 'video.mp4';
  return `attachment; filename="${ascii}"; filename*=UTF-8''${encodeURIComponent(clean).replace(/['()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase())}`;
}
async function serveRemuxedTs(req: express.Request, res: express.Response, messageId: number, mtMedia: any) {
  res.setTimeout(0); // the first conversion of a long file can take minutes; the job runs on either way
  const out = await getRemuxedMp4(messageId, mtMedia);
  if (!out) {
    if (!res.headersSent) res.status(503).json({ ok: false, busy: true, error: BUSY_MSG });
    return;
  }
  res.setHeader('Content-Disposition', ppContentDisposition(res.locals.dlName));
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Cache-Control', 'public, max-age=604800, s-maxage=604800, stale-while-revalidate=86400');
  res.sendFile(out, { headers: { 'Content-Type': 'video/mp4' } }, (err: any) => {
    if (err && !res.headersSent) res.status(err.status || 500).end();
  });
}

let ppDlActive = 0;
const ppDlMax = () => Math.max(1, Number(process.env.PP_DL_MAX) || 4);
/** null = admitted; otherwise the reason. Waits for a free slot up to 25s. */
async function ppDlAdmit(req: express.Request): Promise<string | null> {
  const deadline = Date.now() + 25_000;
  let gone = false; req.on('close', () => { gone = true; });
  for (;;) {
    const rssMb = process.memoryUsage().rss / 1048576;
    const memCap = Number(process.env.PP_DL_RSS_MB) || Math.round(effectiveMemBytes() / 1048576 * 0.93);
    if (rssMb > memCap) { try { ppGc?.(); } catch { /* ignore */ } if (Date.now() > deadline) return 'memory'; }
    else if (ppDlActive >= ppDlMax()) { if (Date.now() > deadline) return 'slots'; }
    else return null;
    if (gone) return 'gone';
    await new Promise((r) => setTimeout(r, 600));
  }
}
function ppDlBusyPage(req: express.Request, res: express.Response, why: string) {
  LOAD.shed['dl_' + why] = (LOAD.shed['dl_' + why] || 0) + 1;
  if (res.headersSent || why === 'gone') { try { res.destroy(); } catch { /* ignore */ } return; }
  res.setHeader('Retry-After', '8'); res.setHeader('Cache-Control', 'no-store');
  if (String(req.headers.accept || '').includes('text/html')) {
    res.status(503).type('html').send('<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><meta http-equiv=refresh content="8"><body style="font-family:sans-serif;background:#0f172a;color:#fff;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;text-align:center"><div style="padding:24px"><div style="font-size:42px">⏳</div><h2>Download line me hai</h2><p>Abhi bahut log download kar rahe hain. Ye page 8 second me khud dobara try karega. Aapka download credit surakshit hai.</p></div>');
  } else res.status(503).json({ ok: false, busy: true, error: BUSY_MSG });
}
/** Full-file download (dl=1): 200 + Content-Length for the whole file (or 206 for a resume), streamed chunk by chunk with
 *  a small prefetch window. The normal player path answers a plain GET with only the first ~6 MB (a 206 window), which a
 *  browser download cannot use. Returns true when it answered. */
async function serveDownload(req: express.Request, res: express.Response, item: any): Promise<boolean> {
  const messageId = Number(item?.telegramMessageId || 0);
  if (!messageId) return false;
  const mt: any = await withTimeout(resolveMtprotoMedia(messageId, item.telegramChatId || botState.channelId), 20000, 'dl resolve').catch(() => null);
  if (!mt || !mt.size) { console.warn('[dl] resolve failed for message', messageId); res.status(503).json({ ok: false, error: 'Download abhi start nahi ho paya, dobara try karein.' }); return true; }
  const total = Number(mt.size);
  let start = 0, end = total - 1, partial = false;
  const m = /^bytes=(\d*)-(\d*)$/.exec(String(req.headers.range || ''));
  if (m && (m[1] || m[2])) {
    partial = true;
    if (m[1] === '') start = Math.max(0, total - parseInt(m[2], 10));
    else { start = parseInt(m[1], 10); if (m[2]) end = Math.min(end, parseInt(m[2], 10)); }
    if (start >= total || start > end) { res.status(416); res.setHeader('Content-Range', `bytes */${total}`); res.end(); return true; }
  }
  res.setTimeout(0);
  res.status(partial ? 206 : 200);
  res.setHeader('Content-Type', mt.mimeType || 'video/mp4');
  res.setHeader('Accept-Ranges', 'bytes');
  res.setHeader('Content-Length', String(end - start + 1));
  if (partial) res.setHeader('Content-Range', `bytes ${start}-${end}/${total}`);
  res.setHeader('Content-Disposition', ppContentDisposition(res.locals.dlName || 'video.mp4'));
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.flushHeaders();
  let closed = false; res.on('close', () => { closed = true; });
  const first = Math.floor(start / CHUNK_SIZE) * CHUNK_SIZE, last = Math.floor(end / CHUNK_SIZE) * CHUNK_SIZE;
  const DEPTH = Math.max(2, Math.min(12, Number(process.env.PP_DL_PREFETCH) || 6));
  const q = new Map<number, Promise<Buffer | null>>();
  const pull = (off: number) => { if (off <= last && !q.has(off)) q.set(off, fetchMtprotoAlignedChunk(messageId, off, mt)); };
  for (let i = 0; i < DEPTH; i++) pull(first + i * CHUNK_SIZE);
  let skip = start - first, left = end - start + 1, sent = 0;
  for (let off = first; off <= last && left > 0 && !closed; off += CHUNK_SIZE) {
    let buf = await q.get(off)!; q.delete(off);
    if (!buf && !closed) buf = await fetchMtprotoAlignedChunk(messageId, off, mt).catch(() => null);
    if (!buf) { console.warn('[dl] chunk missing at', off, 'of', total, 'sent', sent, '; closing'); res.destroy(); return true; }
    pull(off + DEPTH * CHUNK_SIZE);
    if (skip > 0) { buf = buf.subarray(skip); skip = 0; }
    if (buf.length > left) buf = buf.subarray(0, left);
    left -= buf.length; sent += buf.length;
    if (!(await writeDrain(res, buf))) return true;
  }
  if (!closed) res.end();
  return true;
}

// 3. PROTECTED VIDEO STREAM ENDPOINT (Blocks direct browser URL open & download managers!)
async function handleProtectedVideoStream(req: express.Request, res: express.Response) {
  const paramId = String(req.params.opaqueId || req.params.lectureId || '');
  const ticket = String(req.query.st || '');

  // Block direct navigation in browser address bar or "Save Link As" (only when not a video Range request).
  // dl=1 requests come from the quota-gated /api/dl/grant flow, so they skip this block and get an attachment name.
  const wantDownload = String(req.query.dl || '') === '1';
  const secFetchDest = String(req.headers['sec-fetch-dest'] || '').toLowerCase();
  const acceptHeader = String(req.headers['accept'] || '').toLowerCase();
  if (
    !wantDownload && !req.headers.range &&
    (secFetchDest === 'document' ||
      secFetchDest === 'iframe' ||
      acceptHeader.includes('text/html'))
  ) {
    return res
      .status(403)
      .send('403 Forbidden — Direct media access or downloading is disabled.');
  }

  // Require valid JS session ticket
  if (!verifyStreamTicket(paramId, ticket)) {
    return res.status(403).json({
      ok: false,
      error: 'Invalid or expired playback session.',
    });
  }

  let syncedItem = findLectureByOpaqueOrId(paramId);
  if (!syncedItem) {
    syncedItem = findLectureByOpaqueOrId(paramId);
  }
  if (!syncedItem) {
    return res.status(404).json({
      ok: false,
      error: 'Media not found.',
    });
  }
  if (wantDownload) res.locals.dlName = (String((syncedItem as any).title || 'video').replace(/["\\\r\n]/g, '').trim().slice(0, 80) || 'video') + '.mp4';

  lastActiveStreamTimestamp = Date.now();
  // a NEW viewer waits when the server is full; a viewer already watching (range from the middle) continues
  if (wantDownload) {
    // Downloads get their own admission (a dedicated download node would otherwise shed them on the video-player memory/lag
    // limits): at most PP_DL_MAX at once, shed only on real memory pressure. A full house queues up to ~25s, then answers
    // a small auto-retrying page instead of raw JSON.
    const why = await ppDlAdmit(req);
    if (why) { res.locals.deferRefund = true; return ppDlBusyPage(req, res, why); }
    ppDlActive++; let rel = false; const relOnce = () => { if (!rel) { rel = true; ppDlActive--; } };
    res.on('close', relOnce); res.on('finish', relOnce);
  } else {
  const busyWhy = overloaded('stream');
  if (busyWhy && !String(req.headers.range || '').match(/bytes=[1-9]/)) return sendBusy(res, busyWhy);
  }
  trackStream(res);
  egressTrack(res);
  res.setTimeout(120_000, () => res.destroy());

  const fileId = syncedItem.telegramFileId || '';
  const messageId = syncedItem.telegramMessageId || 0;

  if (wantDownload && messageId > 0 && (await serveDownload(req, res, syncedItem))) return;

  res.setHeader('Content-Disposition', ppContentDisposition(res.locals.dlName));
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Cache-Control', 'private, max-age=3600');

  // 00) MPEG-TS bytes under an mp4 name: serve the remuxed mp4 (see serveRemuxedTs)
  if (messageId > 0) {
    const mtSniff = await withTimeout(
      resolveMtprotoMedia(messageId, syncedItem.telegramChatId || botState.channelId),
      15000,
      'resolve media'
    ).catch(() => null);
    if (mtSniff && (await ppIsMpegTs(messageId, mtSniff).catch(() => false))) {
      return serveRemuxedTs(req, res, messageId, mtSniff);
    }
  }

  // 0) Instant 0ms RAM Buffer Hit (if video was already cached in RAM)
  const cachedFull = ramFullVideoBufferCache.get(messageId);
  if (cachedFull) {
    serveVideoBufferRange(req, res, cachedFull.buf, cachedFull.mimeType);
    return;
  }

  // A) Fast Direct Stream (<20MB videos via Bot API CDN + Background Full-RAM Caching)
  if (
    fileId &&
    botState.botToken &&
    (!syncedItem.fileSize || syncedItem.fileSize <= 20 * 1024 * 1024)
  ) {
    const resolved = await resolveTelegramFileUrl(fileId);
    if (resolved && !resolved.isTooBig && resolved.url) {
      // Trigger single background full-buffer download into RAM so subsequent seeks are 0ms
      if (
        messageId > 0 &&
        !ramFullVideoBufferCache.has(messageId) &&
        !inFlightFullVideoPromises.has(messageId)
      ) {
        const dlPromise = (async () => {
          try {
            const fullResp = await fetch(resolved.url);
            if (fullResp.ok) {
              const arr = await fullResp.arrayBuffer();
              const buf = Buffer.from(arr);
              if (buf.length > 0 && buf.length <= 25 * 1024 * 1024) {
                setRamFullVideo(
                  messageId,
                  buf,
                  fullResp.headers.get('content-type') || 'video/mp4'
                );
              }
              return buf;
            }
          } catch {
            // ignore background cache error
          } finally {
            inFlightFullVideoPromises.delete(messageId);
          }
          return null;
        })();
        inFlightFullVideoPromises.set(messageId, dlPromise);
      }

      try {
        const headers: Record<string, string> = {};
        if (req.headers.range) {
          headers['Range'] = req.headers.range;
        }
        const upstream = await fetch(resolved.url, { headers });
        res.status(upstream.status);
        res.setHeader(
          'Content-Type',
          upstream.headers.get('content-type') || 'video/mp4'
        );
        res.setHeader('Accept-Ranges', 'bytes');
        if (upstream.headers.get('content-length')) {
          res.setHeader('Content-Length', upstream.headers.get('content-length')!);
        }
        if (upstream.headers.get('content-range')) {
          res.setHeader('Content-Range', upstream.headers.get('content-range')!);
        }
        res.flushHeaders();

        if (upstream.body) {
          Readable.fromWeb(upstream.body as any).pipe(res);
        } else {
          res.end();
        }
        return;
      } catch {
        // fallback to MTProto
      }
    }
  }

  // B) Ultra-Fast Pinned-RAM MTProto Byte-Range Stream (with prioritized current-chunk delivery)
  if (messageId > 0) {
    try {
      const mtMedia = await resolveMtprotoMedia(
        messageId,
        syncedItem.telegramChatId || botState.channelId
      );
      if (!mtMedia) {
        return res.status(404).json({
          ok: false,
          error: 'Media unavailable.',
        });
      }

      const totalSize = mtMedia.size;
      const rangeHeader = req.headers.range;

      // Deliver full moov atom + initial video/audio keyframes in ONE single HTTP 206 response (~0.5s-1.8s)!
      // 6 MB first window on every DC: the moov on these lectures is 2.5–4 MB, so the
      // whole moov + first keyframes arrive in ONE 206 (no second round trip on mobile).
      const INITIAL_HEADER_WINDOW = CHUNK_SIZE * 12;
      const PLAYBACK_RANGE_WINDOW = CHUNK_SIZE * 4; // 2.00 MB on subsequent ranges

      let start = 0;
      let end = Math.min(INITIAL_HEADER_WINDOW - 1, totalSize - 1);

      if (rangeHeader) {
        const parts = rangeHeader.replace(/bytes=/, '').split('-');
        start = Math.max(0, parseInt(parts[0], 10) || 0);
        // the index (moov) of many lectures sits in the last few MB: send that whole tail in ONE answer
        const tailLen = totalSize - start;
        const capBytes =
          start < INITIAL_HEADER_WINDOW
            ? INITIAL_HEADER_WINDOW - start
            : tailLen <= 8 * 1024 * 1024 && start > totalSize * 0.9
              ? tailLen
              : PLAYBACK_RANGE_WINDOW;
        if (parts[1]) {
          const requestedEnd = parseInt(parts[1], 10);
          end = Math.min(
            isNaN(requestedEnd) ? totalSize - 1 : requestedEnd,
            start + capBytes - 1,
            totalSize - 1
          );
        } else {
          end = Math.min(start + capBytes - 1, totalSize - 1);
        }
      }

      if (start >= totalSize || start > end) {
        res.status(416);
        res.setHeader('Content-Range', `bytes */${totalSize}`);
        res.end();
        return;
      }

      const contentLength = end - start + 1;

      // 0) INSTANT 0ms LOCAL DISK/RAM HEADER HIT (<1ms moov atom delivery!)
      const hdrBuf = getLocalVideoHeader(messageId, syncedItem.docId);
      if (hdrBuf && start < hdrBuf.length) {
        if (!mtprotoClient) {
          getMtprotoClient().catch(() => {});
        }

        if (end < hdrBuf.length) {
          const slice = hdrBuf.subarray(start, end + 1);
          res.setHeader('Content-Type', mtMedia.mimeType || 'video/mp4');
          res.setHeader('Accept-Ranges', 'bytes');
          res.setHeader('Content-Range', `bytes ${start}-${end}/${totalSize}`);
          res.setHeader('Content-Length', String(slice.length));
          res.setHeader(
            'Cache-Control',
            'public, max-age=604800, s-maxage=604800, stale-while-revalidate=86400'
          );
          res.setHeader('ETag', pp2Etag(messageId, totalSize)); // one ETag per FILE (not per range) so browsers can reuse cached ranges
          res.status(206);
          res.end(slice);
          return;
        }
      }

      res.status(206);
      res.setHeader('Content-Type', mtMedia.mimeType || 'video/mp4');
      res.setHeader('Accept-Ranges', 'bytes');
      res.setHeader('Content-Range', `bytes ${start}-${end}/${totalSize}`);
      res.setHeader('Content-Length', String(contentLength));
      res.setHeader(
        'Cache-Control',
        'public, max-age=604800, s-maxage=604800, stale-while-revalidate=86400'
      );
      res.setHeader('ETag', pp2Etag(messageId, totalSize)); // one ETag per FILE (not per range) so browsers can reuse cached ranges
      res.flushHeaders();

      const firstAligned = Math.floor(start / CHUNK_SIZE) * CHUNK_SIZE;
      const lastAligned = Math.floor(end / CHUNK_SIZE) * CHUNK_SIZE;

      let clientClosed = false;
      req.on('close', () => {
        clientClosed = true;
      });

      const alignedOffsets: number[] = [];
      for (
        let alignedOffset = firstAligned;
        alignedOffset <= lastAligned;
        alignedOffset += CHUNK_SIZE
      ) {
        alignedOffsets.push(alignedOffset);
      }

      lastActiveStreamTimestamp = Date.now();

      // Multiplex all 512KB chunk requests in parallel via Api.upload.GetFile (~600ms for 4MB!)
      const chunkPromises = alignedOffsets.map((offset) =>
        fetchMtprotoAlignedChunk(messageId, offset, mtMedia)
      );

      let skipBytes = start - firstAligned;
      let remainingToWrite = contentLength;

      // read-ahead: while this window is sent, pull the next chunks (low priority) so the player's
      // next range request is served from RAM/disk instead of waiting on Telegram
      {
        const RA0 = Math.max(0, Number(process.env.PP_READAHEAD_CHUNKS ?? 8));
        for (let j = 1; j <= RA0; j++) {
          const off = lastAligned + j * CHUNK_SIZE;
          if (off >= totalSize) break;
          fetchMtprotoAlignedChunk(messageId, off, mtMedia, false, true).catch(() => null);
        }
      }

      for (let i = 0; i < chunkPromises.length; i++) {
        if (clientClosed || remainingToWrite <= 0) break;
        let chunkBuf = await chunkPromises[i];
        // one retry for a chunk that failed: a short body under a promised Content-Length is what
        // makes the player stall/glitch
        if (!chunkBuf && !clientClosed) chunkBuf = await fetchMtprotoAlignedChunk(messageId, alignedOffsets[i], mtMedia).catch(() => null);
        if (!chunkBuf && !clientClosed) {
          // cannot deliver the promised bytes: cut the connection so the player re-requests at once,
          // instead of waiting on a response that never completes
          res.destroy();
          return;
        }
        if (!chunkBuf || clientClosed) break;

        let slice = chunkBuf;
        if (skipBytes > 0) {
          slice = slice.subarray(skipBytes);
          skipBytes = 0;
        }
        if (slice.length > remainingToWrite) {
          slice = slice.subarray(0, remainingToWrite);
        }
        remainingToWrite -= slice.length;
        if (!(await writeDrain(res, slice))) return;
      }

      res.end();
      return;
    } catch (err) {
      console.error('Stream error:', err);
    }
  }

  res.status(404).json({
    ok: false,
    error: 'Stream unavailable.',
  });
}

app.get('/api/_remux', (req, res) => {
  if (!setupKeyOk(req)) return res.status(403).json({ ok: false });
  let freeGB: number | null = null;
  try { const s = fs.statfsSync(DATA_DIR); freeGB = Math.round((Number(s.bavail) * Number(s.bsize)) / 1e8) / 10; } catch { /* none */ }
  let files: string[] = [];
  try { files = fs.readdirSync(path.join(DATA_DIR, 'remux')).slice(0, 200); } catch { /* none */ }
  res.json({ ok: true, ffmpeg: ppFfmpegAvailable(), freeGB, remuxed: files, running: [...remuxJobs.keys()] });
});
const dlOkTickets = new Set<string>();
const dlRefunded = new Set<string>();
app.get('/api/media/stream/:opaqueId', async (req, res) => {
  const uid = String(req.query.u || '');
  const track = req.query.dl === '1' && /^[A-Za-z0-9_-]{20,40}$/.test(uid);
  const key = track ? uid + '|' + String(req.params.opaqueId) + '|' + String(req.query.st || '') : '';
  if (track) res.on('close', () => {
    const code = res.statusCode;
    if (code >= 200 && code < 400 && (res.writableFinished || (res.socket?.bytesWritten || 0) > 4096)) { dlOkTickets.add(key); if (dlOkTickets.size > 5000) dlOkTickets.clear(); return; }
    if (dlOkTickets.has(key) || dlRefunded.has(key)) return;
    if (code < 400 && (res.socket?.bytesWritten || 0) > 4096) return;
    const doRefund = () => {
      if (dlOkTickets.has(key) || dlRefunded.has(key)) return;
      dlRefunded.add(key); if (dlRefunded.size > 5000) dlRefunded.clear();
      (dlStoreRef as any)?.refund?.(uid, String(req.params.opaqueId)).then(() => console.log('[dl] refunded credit after failed download (status ' + code + ')')).catch((e: any) => console.warn('[dl] refund failed:', String(e?.message || e).slice(0, 120)));
    };
    // busy page: the browser retries the same ticket, so wait for it; refund only if no download succeeded within 10 min
    if ((res as any).locals?.deferRefund) { setTimeout(doRefund, 10 * 60_000).unref?.(); return; }
    doRefund();
  });
  try { await handleProtectedVideoStream(req, res); }
  catch (e: any) { console.error('[stream] handler error:', String(e?.message || e).slice(0, 200)); if (!res.headersSent) res.status(500).json({ ok: false, error: 'Stream error.' }); else res.destroy(); }
});
app.get('/api/stream/video/:lectureId', handleProtectedVideoStream);

// ─────────────────────────────────────────────────────────────────────────────
// FAST-START STREAM: the same video, served as fragmented MP4 built on the fly.
// The original files carry a 2.5–4 MB moov that a phone must download before the
// first frame. Here the player only needs ~30 KB of header + the first frames, so it
// starts after ~0.3–0.5 MB instead of ~3–4 MB. Nothing is re-encoded or re-uploaded:
// every media byte is the original Telegram byte (see fmp4.ts). Any problem → 307 to
// the classic /api/media/stream URL, so playback never gets worse than before.
// ─────────────────────────────────────────────────────────────────────────────
const fragIndexCache = new Map<number, Promise<FragIndex | null>>();

async function readOriginalHead(messageId: number, docId: string | undefined, mtMedia: any): Promise<Buffer | null> {
  const local = getLocalVideoHeader(messageId, docId);
  if (local) {
    const me = moovEnd(local);
    if (me && me > 0) return local.subarray(0, me);
  }
  let head = Buffer.alloc(0);
  // most lectures keep their index (moov) in the last few MB: ask for that tail in the same round
  // as the head, so a cold start needs one storage round trip instead of three
  const total0 = Number(mtMedia?.size || 0);
  if (total0 > 16 * CHUNK_SIZE) {
    for (let a = Math.floor((total0 - 8 * CHUNK_SIZE) / CHUNK_SIZE) * CHUNK_SIZE; a < total0; a += CHUNK_SIZE) {
      fetchMtprotoAlignedChunk(messageId, a, mtMedia, true).catch(() => null);
    }
  }
  for (let round = 0; round < 6; round++) {
    const offs = [0, 1, 2, 3].map((i) => head.length + i * CHUNK_SIZE).filter((o) => o < mtMedia.size);
    if (!offs.length) break;
    const bufs = await Promise.all(offs.map((o) => fetchMtprotoAlignedChunk(messageId, o, mtMedia, true)));
    for (const b of bufs) {
      if (!b) return null;
      head = Buffer.concat([head, b]);
    }
    const me = moovEnd(head);
    if (me === -1) return readTailMoovHead(messageId, head, mtMedia); // moov after mdat: ftyp + tail moov
    if (me) return head.subarray(0, me);
  }
  return null;
}

/** For files whose 'moov' sits after 'mdat': returns ftyp + moov (stco offsets are absolute, so the
 * fragment index built from it maps straight onto the original bytes). */
async function readTailMoovHead(messageId: number, head: Buffer, mtMedia: any): Promise<Buffer | null> {
  const total = Number(mtMedia?.size || 0);
  if (!total) return null;
  let off = 0;
  let ftyp: Buffer | null = null;
  let moovStart = -1;
  while (off + 8 <= head.length) {
    let size = head.readUInt32BE(off);
    const type = head.toString('latin1', off + 4, off + 8);
    if (size === 1 && off + 16 <= head.length) size = Number(head.readBigUInt64BE(off + 8));
    if (size === 0) return null;
    if (size < 8) return null;
    if (type === 'ftyp') ftyp = head.subarray(off, off + size);
    if (type === 'mdat') {
      moovStart = off + size;
      break;
    }
    off += size;
  }
  if (moovStart <= 0 || moovStart + 8 > total) return null;
  const readRange = async (s: number, e: number): Promise<Buffer | null> => {
    const parts: Buffer[] = [];
    const offs: number[] = [];
    for (let a = Math.floor(s / CHUNK_SIZE) * CHUNK_SIZE; a < e; a += CHUNK_SIZE) offs.push(a);
    const bufs = await Promise.all(offs.map((a) => fetchMtprotoAlignedChunk(messageId, a, mtMedia, true)));
    for (const b of bufs) {
      if (!b) return null;
      parts.push(b);
    }
    const all = Buffer.concat(parts);
    const base = offs[0];
    return all.subarray(s - base, Math.min(all.length, e - base));
  };
  // walk boxes after mdat until 'moov' (skips 'free'/'udta' etc.)
  let p = moovStart;
  for (let guard = 0; guard < 8 && p + 8 <= total; guard++) {
    const h = await readRange(p, Math.min(total, p + 16));
    if (!h || h.length < 8) return null;
    let size = h.readUInt32BE(0);
    const type = h.toString('latin1', 4, 8);
    if (size === 1 && h.length >= 16) size = Number(h.readBigUInt64BE(8));
    if (size === 0) size = total - p;
    if (size < 8) return null;
    if (type === 'moov') {
      if (size > 64 * 1024 * 1024 || p + size > total) return null;
      const moov = await readRange(p, p + size);
      if (!moov || moov.length !== size) return null;
      const ft = ftyp || Buffer.from('0000001c6674797069736f6d0000020069736f6d69736f326d703431', 'hex');
      return Buffer.concat([ft, moov]);
    }
    p += size;
  }
  return null;
}

// Fast-start indexes: ~3–6 MB each for a 1-hour lecture. Kept on DISK (ppDisk, key x<chat>_<msg>) and only a few
// in RAM (count + byte cap), so warm-ups of thousands of lectures never fill the 0.5 GB box (Nov 1 2026, lean build).
const FRAG_INDEX_MAX = Number(process.env.PP_FRAG_INDEX_MAX) || 8;
const FRAG_RAM_BYTES = (Number(process.env.PP_FRAG_RAM_MB) || 40) * 1024 * 1024;
function fragDiskKey(messageId: number, mtMedia: any) {
  return `x${String(mtMedia?.chatId || botState.channelId || '').replace(/[^0-9]/g, '')}_${messageId}`;
}
function fragEncode(ix: FragIndex): Buffer {
  const meta = { o: ix.originalSize, v: ix.virtualSize, d: ix.durationSec, h: ix.head.length, f: ix.frags.map((f) => [f.vStart, f.oStart, f.oEnd, f.moof.length, f.mdatHdr.length]) };
  const js = Buffer.from(JSON.stringify(meta));
  const hdr = Buffer.alloc(8);
  hdr.write('PPX2', 0, 'latin1');
  hdr.writeUInt32LE(js.length, 4);
  return Buffer.concat([hdr, js, ix.head, ...ix.frags.flatMap((f) => [f.moof, f.mdatHdr])]);
}
function fragDecode(b: Buffer, size: number): FragIndex | null {
  try {
    if (b.length < 8 || b.toString('latin1', 0, 4) !== 'PPX2') return null;
    const jl = b.readUInt32LE(4);
    const m = JSON.parse(b.toString('utf8', 8, 8 + jl));
    if (Number(m.o) !== Number(size)) return null;
    let off = 8 + jl;
    const head = b.subarray(off, off + m.h); off += m.h;
    const frags = (m.f as number[][]).map(([vStart, oStart, oEnd, ml, hl]) => {
      const moof = b.subarray(off, off + ml); off += ml;
      const mdatHdr = b.subarray(off, off + hl); off += hl;
      return { vStart, moof, mdatHdr, oStart, oEnd };
    });
    if (off !== b.length) return null;
    return { originalSize: m.o, virtualSize: m.v, head, frags, durationSec: m.d };
  } catch {
    return null;
  }
}
function fragTrim() {
  let total = 0;
  for (const v of fragIndexBytes.values()) total += v;
  while (fragIndexCache.size > 1 && (fragIndexCache.size > FRAG_INDEX_MAX || total > FRAG_RAM_BYTES)) {
    const k = fragIndexCache.keys().next().value as number;
    if (k === undefined) break;
    fragIndexCache.delete(k);
    total -= fragIndexBytes.get(k) || 0;
    fragIndexBytes.delete(k);
  }
}
async function loadOrBuildFragIndex(messageId: number, docId: string | undefined, mtMedia: any, toDisk = true): Promise<FragIndex | null> {
  const dk = fragDiskKey(messageId, mtMedia);
  const disk = await ppDisk.get(dk);
  if (disk) {
    if (disk.length === 4 && disk.toString('latin1') === 'PPN2') return null; // known: original stream only
    const ix = fragDecode(disk, mtMedia.size);
    if (ix) return ix;
  }
  const head = await readOriginalHead(messageId, docId, mtMedia);
  if (!head) return null;
  const ix = buildFragIndex(head, mtMedia.size);
  if (toDisk) {
    try { ppDisk.put(dk, ix ? fragEncode(ix) : Buffer.from('PPN2', 'latin1')); } catch {}
  }
  return ix;
}
/** Background/prefetch warm: make sure the index is on disk, without holding it in RAM. */
async function warmFragIndexToDisk(messageId: number, docId: string | undefined, mtMedia: any): Promise<void> {
  if (fragIndexCache.has(messageId) || ppDisk.has(fragDiskKey(messageId, mtMedia))) return;
  await loadOrBuildFragIndex(messageId, docId, mtMedia, true).catch(() => null);
}
function getFragIndex(messageId: number, docId: string | undefined, mtMedia: any): Promise<FragIndex | null> {
  let p = fragIndexCache.get(messageId);
  if (p) {
    fragIndexCache.delete(messageId); // LRU: most recent at the end
    fragIndexCache.set(messageId, p);
  }
  if (!p) {
    p = (async () => {
      try {
        const ix = await loadOrBuildFragIndex(messageId, docId, mtMedia, true);
        try {
          if (ix && fragIndexCache.get(messageId) === p) {
            let b = ix.head.length;
            for (const f of ix.frags) b += f.moof.length + f.mdatHdr.length;
            fragIndexBytes.set(messageId, b);
            fragTrim();
          }
        } catch {}
        return ix;
      } catch (err) {
        console.error('[fstream] index error', messageId, err);
        return null;
      }
    })();
    fragIndexCache.set(messageId, p);
    fragTrim();
    p.then((ix) => {
      if (!ix) setTimeout(() => { if (fragIndexCache.get(messageId) === p) { fragIndexCache.delete(messageId); fragIndexBytes.delete(messageId); } }, 60000);
    });
  }
  return p;
}

async function handleFastStartStream(req: express.Request, res: express.Response) {
  const paramId = String(req.params.opaqueId || '');
  const ticket = String(req.query.st || '');
  const classicUrl = `/api/media/stream/${encodeURIComponent(paramId)}?st=${encodeURIComponent(ticket)}`;
  const secFetchDest = String(req.headers['sec-fetch-dest'] || '').toLowerCase();
  if (!req.headers.range && (secFetchDest === 'document' || secFetchDest === 'iframe')) {
    return res.status(403).send('403 Forbidden — Direct media access or downloading is disabled.');
  }
  if (!verifyStreamTicket(paramId, ticket)) {
    return res.status(403).json({ ok: false, error: 'Invalid or expired playback session.' });
  }
  let syncedItem = findLectureByOpaqueOrId(paramId);
  if (!syncedItem) {
    syncedItem = findLectureByOpaqueOrId(paramId);
  }
  if (!syncedItem) return res.status(404).json({ ok: false, error: 'Media not found.' });
  // Seek fix 2 (Nov 3 2026): Chrome/Android hangs on many seeks (backward and some forward) in the
  // fragmented fast-start stream for ALL lecture types, not only the audio-delay batch (measured: 2 of 4
  // seeks >25 s on fstream vs ~1 s on the original stream, same file). The original stream is now the
  // default for everyone; PP_FSTREAM=1 brings fast-start back.
  if (process.env.PP_FSTREAM !== '1') return res.redirect(307, classicUrl);
  const busyWhy = overloaded('stream');
  if (busyWhy && !req.headers.range?.toString().match(/bytes=[1-9]/)) return sendBusy(res, busyWhy);
  trackStream(res);
  egressTrack(res);
  res.setTimeout(120_000, () => res.destroy());
  const messageId = syncedItem.telegramMessageId || 0;
  // small files (Bot API path) are already quick: classic stream
  if (!messageId || (syncedItem.fileSize && syncedItem.fileSize <= 20 * 1024 * 1024)) {
    return res.redirect(307, classicUrl);
  }
  lastActiveStreamTimestamp = Date.now();
  try {
    const mtMedia = await withTimeout(
      resolveMtprotoMedia(messageId, syncedItem.telegramChatId || botState.channelId),
      15000,
      'resolve media'
    ).catch(() => null);
    if (!mtMedia) return res.redirect(307, classicUrl);
    if (await ppIsMpegTs(messageId, mtMedia).catch(() => false)) return serveRemuxedTs(req, res, messageId, mtMedia);
    const ix = await withTimeout(getFragIndex(messageId, syncedItem.docId, mtMedia), 20000, 'frag index').catch(() => null);
    if (!ix) return res.redirect(307, classicUrl);

    const total = ix.virtualSize;
    // bytes per answer: phones keep an answer open while they play it, so a smaller answer frees the
    // connection sooner (more viewers per server); PP_FSTREAM_WINDOW_KB tunes it
    const WINDOW = Math.max(256, Number(process.env.PP_FSTREAM_WINDOW_KB) || 2048) * 1024;
    let start = 0;
    let end = Math.min(WINDOW - 1, total - 1);
    const m = /bytes=(\d*)-(\d*)/.exec(String(req.headers.range || ''));
    if (m) {
      start = m[1] ? parseInt(m[1], 10) : Math.max(0, total - parseInt(m[2] || '0', 10));
      const reqEnd = m[1] && m[2] ? parseInt(m[2], 10) : total - 1;
      end = Math.min(reqEnd, start + WINDOW - 1, total - 1);
    }
    if (start >= total || start > end) {
      res.status(416).setHeader('Content-Range', `bytes */${total}`);
      return res.end();
    }
    res.status(206);
    res.setHeader('Content-Type', 'video/mp4');
    res.setHeader('Accept-Ranges', 'bytes');
    res.setHeader('Content-Range', `bytes ${start}-${end}/${total}`);
    res.setHeader('Content-Length', String(end - start + 1));
    res.setHeader('Content-Disposition', ppContentDisposition(res.locals.dlName));
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Cache-Control', 'public, max-age=604800, s-maxage=604800, stale-while-revalidate=86400');
    res.setHeader('ETag', pp2Etag(messageId, -total));
    res.flushHeaders();

    let clientClosed = false;
    req.on('close', () => { clientClosed = true; });
    const pieces = mapRange(ix, start, end);
    const hdr = getLocalVideoHeader(messageId, syncedItem.docId);
    // start every needed Telegram chunk at once (in order of use)
    const chunkPromises = new Map<number, Promise<Buffer | null>>();
    for (const p of pieces) {
      if (p.kind !== 'orig') continue;
      if (hdr && p.end < hdr.length) continue;
      for (let o = Math.floor(p.start / CHUNK_SIZE) * CHUNK_SIZE; o <= p.end; o += CHUNK_SIZE) {
        if (!chunkPromises.has(o)) chunkPromises.set(o, fetchMtprotoAlignedChunk(messageId, o, mtMedia));
      }
    }
    // READ-AHEAD (Nov 1 2026, seek fix): while this answer streams, start loading the next few MB of the
    // original file from storage into the disk cache, so the player's next range (after a seek or during
    // playback) is served from disk instead of waiting on storage. Low priority, bounded, skipped when busy.
    try {
      let lastOrig = -1;
      for (const p of pieces) if (p.kind === 'orig' && p.end > lastOrig) lastOrig = p.end;
      const RA = Math.max(0, Number(process.env.PP_READAHEAD_CHUNKS ?? 8));
      if (lastOrig >= 0 && RA > 0 && ppTgGate.active < 12 && !overloaded('stream')) {
        const size = Number(mtMedia.size || syncedItem.fileSize || 0);
        const from = (Math.floor(lastOrig / CHUNK_SIZE) + 1) * CHUNK_SIZE;
        for (let i = 0, o = from; i < RA && (!size || o < size); i++, o += CHUNK_SIZE) {
          const k = `${messageId}:${o}`;
          if (ramVideoChunkCache.has(k) || pinnedHeadTailChunks.has(k) || inFlightChunkPromises.has(k)) continue;
          if (ppDisk.has(ppDiskKey(messageId, mtMedia?.chatId, o))) continue;
          fetchMtprotoAlignedChunk(messageId, o, mtMedia, false, true).catch(() => null);
        }
      }
    } catch {}
    for (const p of pieces) {
      if (clientClosed) break;
      if (p.kind === 'bytes') { if (!(await writeDrain(res, p.buf))) return; continue; }
      if (hdr && p.end < hdr.length) { if (!(await writeDrain(res, hdr.subarray(p.start, p.end + 1)))) return; continue; }
      for (let o = Math.floor(p.start / CHUNK_SIZE) * CHUNK_SIZE; o <= p.end; o += CHUNK_SIZE) {
        const buf = await chunkPromises.get(o)!;
        if (!buf || clientClosed) {
          res.destroy(); // short body → the browser retries this range
          return;
        }
        const s = Math.max(p.start, o) - o;
        const e = Math.min(p.end, o + buf.length - 1) - o;
        if (!(await writeDrain(res, buf.subarray(s, e + 1)))) return;
      }
    }
    res.end();
  } catch (err) {
    console.error('[fstream] error', err);
    if (!res.headersSent) return res.redirect(307, classicUrl);
    res.destroy();
  }
}

app.get('/api/media/fstream/:opaqueId', handleFastStartStream);

// test hook (setup key only): forget every cached byte of one lecture, to measure a truly cold start
app.post('/api/_dropcache', (req, res) => {
  if (!setupKeyOk(req)) return res.status(404).end();
  const lec: any = findLectureByOpaqueOrId(String((req.body || {}).id || ''));
  if (!lec?.telegramMessageId) return res.status(404).json({ ok: false });
  const msgId = Number(lec.telegramMessageId);
  clearRamChunksForMessage(msgId);
  fragIndexCache.delete(msgId);
  prewarmedMessagesSet.delete(msgId);
  ppWarming.delete(msgId);
  const disk = ppDisk.dropPrefix(ppDiskKey(msgId, lec.telegramChatId, 0).replace(/_0$/, '_')) + ppDisk.dropPrefix(ppDiskKey(msgId, lec.telegramChatId, 0).replace(/^c/, 'x').replace(/_0$/, ''));
  res.json({ ok: true, disk });
});


// 4. PROTECTED XOR-OBFUSCATED PDF STREAM ENDPOINT (Cannot be downloaded or opened outside Web Canvas!)
app.get('/api/media/pdf-stream/:opaqueId', async (req, res) => {
  if (false) {
    return res.status(403).json({ ok: false, error: 'Unavailable.' });
  }

  const shieldHeader = req.headers['x-pp-pdf-shield'];
  const secFetchDest = String(req.headers['sec-fetch-dest'] || '').toLowerCase();
  const ticket = String(req.query.st || '');
  const opaqueId = String(req.params.opaqueId || '');

  // Strictly block direct browser navigation or missing custom JS header
  if (
    shieldHeader !== 'pp-canvas-v3' ||
    secFetchDest === 'document' ||
    !verifyStreamTicket(opaqueId, ticket)
  ) {
    return res
      .status(403)
      .send('403 Forbidden — Direct PDF downloading is strictly disabled.');
  }

  let pdfItem = findPdfByOpaqueOrId(opaqueId);
  if (!pdfItem) {
    pdfItem = findPdfByOpaqueOrId(opaqueId);
  }
  if (!pdfItem) {
    return res.status(404).json({ ok: false, error: 'PDF note not found.' });
  }

  const rawPdfBuf = await fetchPdfBufferFromTelegram(pdfItem);
  if (!rawPdfBuf || rawPdfBuf.length === 0) {
    return res.status(404).json({ ok: false, error: 'PDF data unavailable.' });
  }

  // XOR-scramble every byte with 0x5A so network payload is NOT a valid .pdf file!
  const scrambled = Buffer.allocUnsafe(rawPdfBuf.length);
  for (let i = 0; i < rawPdfBuf.length; i++) {
    scrambled[i] = rawPdfBuf[i] ^ 0x5a;
  }

  res.status(200);
  res.setHeader('Content-Type', 'application/octet-stream');
  res.setHeader('Content-Disposition', 'inline; filename="canvas.dat"');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, private');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.send(scrambled);
});


/* ===================== 🛠️ WEB ADMIN PANEL API (Tab, Nov 1 2026) =====================
 * Owner-only JSON API for the separate admin site (pdhaipath-admin.vercel.app).
 * Auth: password (scrypt hash in DATA_DIR/secrets.json, ADMIN_PASSWORD_HASH) → HMAC-signed session
 * token (ADMIN_SESSION_SECRET, 8 h). Login rate-limited. CORS only for the admin origin(s) + pdhaipath.vercel.app.
 * The folder tree lives in siteConfig.adminLayout (saved with saveSiteConfig → local file + pinned cloud
 * state, exactly like the bot's settings). Video/PDF moves + renames use the same override maps as the bot.
 * The public catalog gets a `tree` (ordered, hidden removed) that the site renders as-is. */
const PP_BASE_COURSES_DEF: any[] = [
  {
    id: 'ssc',
    name: 'SSC CGL',
    code: 'CGL',
    color: 'var(--c1)',
    subjects: [
      {
        id: 'math',
        name: 'Maths (गणित)',
        code: 'M',
        color: 'var(--c1)',
        topics: [
          { id: 'pct', name: 'Percentage', videos: [], pdfs: [] },
          { id: 'pl', name: 'Profit & Loss', videos: [], pdfs: [] },
          { id: 'si', name: 'SI & CI', videos: [], pdfs: [] },
          { id: 'tw', name: 'Time & Work', videos: [], pdfs: [] },
          { id: 'alg', name: 'Algebra', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'reas',
        name: 'Reasoning',
        code: 'R',
        color: 'var(--c2)',
        topics: [
          { id: 'ana', name: 'Analogy & Series', videos: [], pdfs: [] },
          { id: 'cod', name: 'Coding-Decoding', videos: [], pdfs: [] },
          { id: 'syl', name: 'Syllogism', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'eng',
        name: 'English',
        code: 'E',
        color: 'var(--c3)',
        topics: [
          { id: 'err', name: 'Error Spotting', videos: [], pdfs: [] },
          { id: 'voc', name: 'Vocab & Idioms', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'gk',
        name: 'General Awareness',
        code: 'GK',
        color: 'var(--c4)',
        topics: [
          { id: 'pol', name: 'Indian Polity', videos: [], pdfs: [] },
          { id: 'his', name: 'Modern History', videos: [], pdfs: [] },
        ],
      },
    ],
  },
  {
    id: 'rrb',
    name: 'Railway RRB NTPC',
    code: 'RRB',
    color: 'var(--c2)',
    subjects: [
      {
        id: 'rmath',
        name: 'Maths (गणित)',
        code: 'M',
        color: 'var(--c2)',
        topics: [
          { id: 'num', name: 'Number System', videos: [], pdfs: [] },
          { id: 'tsd', name: 'Time, Speed & Distance', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'rsci',
        name: 'General Science',
        code: 'GS',
        color: 'var(--c3)',
        topics: [
          { id: 'phy', name: 'Physics', videos: [], pdfs: [] },
          { id: 'chem', name: 'Chemistry & Biology', videos: [], pdfs: [] },
        ],
      },
    ],
  },
  {
    id: 'ibps',
    name: 'Banking IBPS PO',
    code: 'PO',
    color: 'var(--c3)',
    subjects: [
      {
        id: 'quant',
        name: 'Quantitative Aptitude',
        code: 'QA',
        color: 'var(--c3)',
        topics: [
          { id: 'simp', name: 'Simplification', videos: [], pdfs: [] },
          { id: 'di', name: 'Data Interpretation', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'breas',
        name: 'Reasoning Ability',
        code: 'RA',
        color: 'var(--c1)',
        topics: [{ id: 'puz', name: 'Seating & Puzzles', videos: [], pdfs: [] }],
      },
    ],
  },
  {
    id: 'nda',
    name: 'NDA / NA',
    code: 'NDA',
    color: 'var(--c4)',
    subjects: [
      {
        id: 'nmath',
        name: 'Mathematics',
        code: 'M',
        color: 'var(--c4)',
        topics: [
          { id: 'set', name: 'Sets & Relations', videos: [], pdfs: [] },
          { id: 'calc', name: 'Calculus', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'gat',
        name: 'General Ability (GAT)',
        code: 'G',
        color: 'var(--c5)',
        topics: [{ id: 'nphy', name: 'Physics & GK', videos: [], pdfs: [] }],
      },
    ],
  },
  {
    id: 'upp',
    name: 'UP Police Constable',
    code: 'UPP',
    color: 'var(--c5)',
    subjects: [
      {
        id: 'hin',
        name: 'सामान्य हिंदी',
        code: 'हिं',
        color: 'var(--c5)',
        topics: [
          { id: 'san', name: 'संधि', videos: [], pdfs: [] },
          { id: 'sam', name: 'समास', videos: [], pdfs: [] },
        ],
      },
      {
        id: 'upgk',
        name: 'UP GK & GS',
        code: 'UP',
        color: 'var(--c2)',
        topics: [{ id: 'up1', name: 'उत्तर प्रदेश परिचय', videos: [], pdfs: [] }],
      },
    ],
  },
];
const PP_ADMIN_ORIGINS = PP_ADMIN_ORIGINS_EARLY;
const PP_UPLOAD_DIR = dataPath('uploads');
try { fs.mkdirSync(PP_UPLOAD_DIR, { recursive: true }); } catch { /* ignore */ }
const PP_SESSION_TTL_MS = 8 * 3600 * 1000;

type PPTop = { id: string; n: string; hid?: number; ord?: number[]; pord?: number[] };
type PPSub = { id: string; n: string; code?: string; color?: string; hid?: number; tops: PPTop[] };
type PPCourse = { id: string; n: string; code?: string; color?: string; hid?: number; subs: PPSub[] };
type PPLayout = { v: 1; courses: PPCourse[]; hv: number[]; hp: number[]; rm: number[]; rmp: number[]; seededAt?: string };

const ppNorm = (s: any) => String(s || '').toLowerCase().replace(/[^a-z0-9\u0900-\u097F]/g, '');
function ppFind<T extends { n: string; code?: string }>(list: T[], raw: string, useCode = false): T | undefined {
  const t = ppNorm(raw);
  const exact = list.find((x) => ppNorm(x.n) === t || (raw && x.n.trim().toLowerCase() === raw.trim().toLowerCase()));
  if (exact) return exact;
  if (!t) return undefined;
  return list.find((x) => {
    const n = ppNorm(x.n);
    if (!n) return false;
    return (useCode && x.code && ppNorm(x.code) === t) || n.includes(t) || t.includes(n);
  });
}
function ppUniqueId(prefix: string, name: string, taken: Set<string>): string {
  let base = prefix + (ppNorm(name) || 'x').slice(0, 40);
  let id = base;
  let i = 2;
  while (taken.has(id)) id = base + '_' + i++;
  taken.add(id);
  return id;
}
function ppAllIds(L: PPLayout): Set<string> {
  const s = new Set<string>();
  for (const c of L.courses) {
    s.add(c.id);
    for (const sb of c.subs) {
      s.add(sb.id);
      for (const t of sb.tops) s.add(t.id);
    }
  }
  return s;
}

function ppSeedLayout(): PPLayout {
  const L: PPLayout = { v: 1, courses: [], hv: [], hp: [], rm: [], rmp: [], seededAt: new Date().toISOString() };
  for (const c of PP_BASE_COURSES_DEF) {
    L.courses.push({
      id: c.id, n: c.name, code: c.code, color: c.color,
      subs: (c.subjects || []).map((s: any) => ({
        id: s.id, n: s.name, code: s.code, color: s.color,
        tops: (s.topics || []).map((t: any) => ({ id: t.id, n: t.name })),
      })),
    });
  }
  const ids = ppAllIds(L);
  for (const cc of siteConfig.customCourses || []) {
    if (!L.courses.some((c) => c.n.toLowerCase() === String(cc.name).toLowerCase())) {
      const id = ids.has(cc.id) ? ppUniqueId('c_', cc.name, ids) : cc.id;
      ids.add(id);
      L.courses.push({ id, n: cc.name, code: cc.code || 'CRS', color: cc.color || 'var(--c1)', subs: [] });
    }
  }
  return L;
}

function ppLayout(): PPLayout {
  let L = (siteConfig as any).adminLayout as PPLayout | undefined;
  if (!L || L.v !== 1 || !Array.isArray(L.courses)) {
    L = ppSeedLayout();
    (siteConfig as any).adminLayout = L;
    ppSaveLayoutSoon();
  }
  L.hv = Array.isArray(L.hv) ? L.hv : [];
  L.hp = Array.isArray(L.hp) ? L.hp : [];
  L.rm = Array.isArray(L.rm) ? L.rm : [];
  L.rmp = Array.isArray(L.rmp) ? L.rmp : [];
  return L;
}

type PPPlace = { c: PPCourse; s: PPSub; t: PPTop };
/** Place every video/PDF into the layout (exact name first, then the site's old fuzzy rule; else create). */
function ppPlaceAll(L: PPLayout): { v: Map<number, PPPlace>; p: Map<number, PPPlace>; changed: boolean } {
  let changed = false;
  const ids = ppAllIds(L);
  const place = (rc: string, rs: string, rt: string): PPPlace => {
    const cn = (rc || 'SSC CGL').trim();
    const sn = (rs || 'Maths (गणित)').trim();
    const tn = (rt || 'Percentage').trim();
    let c = ppFind(L.courses, cn, true);
    if (!c) {
      c = { id: ppUniqueId('c_', cn, ids), n: cn, code: cn.slice(0, 3).toUpperCase(), color: 'var(--c6)', subs: [] };
      L.courses.push(c);
      changed = true;
    }
    let s = ppFind(c.subs, sn);
    if (!s) {
      s = { id: ppUniqueId('s_', sn, ids), n: sn, code: sn.slice(0, 2).toUpperCase(), color: c.color, tops: [] };
      c.subs.push(s);
      changed = true;
    }
    let t = ppFind(s.tops, tn);
    if (!t) {
      t = { id: ppUniqueId('t_', tn, ids), n: tn };
      s.tops.push(t);
      changed = true;
    }
    return { c, s, t };
  };
  const v = new Map<number, PPPlace>();
  const p = new Map<number, PPPlace>();
  for (const l of [...syncedLecturesQueue].sort((a, b) => a.telegramMessageId - b.telegramMessageId)) {
    v.set(l.telegramMessageId, place(l.courseId, l.subjectId, l.topicId));
  }
  for (const d of [...syncedPdfsQueue].sort((a, b) => a.telegramMessageId - b.telegramMessageId)) {
    p.set(d.telegramMessageId, place(d.courseId, d.subjectId, d.topicId));
  }
  return { v, p, changed };
}

let ppLayoutSaveTimer: NodeJS.Timeout | null = null;
function ppSaveLayoutSoon() {
  if (ppLayoutSaveTimer) return;
  ppLayoutSaveTimer = setTimeout(() => {
    ppLayoutSaveTimer = null;
    saveSiteConfig(siteConfig);
  }, 1500);
}

function ppOrdered(ids: number[], ord?: number[]): number[] {
  if (!ord || !ord.length) return ids;
  const set = new Set(ids);
  const out: number[] = [];
  for (const m of ord) if (set.has(m) && !out.includes(m)) out.push(m);
  for (const m of ids) if (!out.includes(m)) out.push(m);
  return out;
}

/** Public catalog view: ordered tree (hidden removed) + the visible lecture/pdf id sets. */
function ppPublicView(): { tree: any[]; visV: Set<number>; visP: Set<number>; orderV: Map<number, number>; orderP: Map<number, number> } {
  const L = ppLayout();
  const { v, p, changed } = ppPlaceAll(L);
  if (changed) ppSaveLayoutSoon();
  const hv = new Set(L.hv);
  const hp = new Set(L.hp);
  const visV = new Set<number>();
  const visP = new Set<number>();
  const orderV = new Map<number, number>();
  const orderP = new Map<number, number>();
  let ov = 0;
  let op = 0;
  const lecById = new Map<number, SyncedTelegramLecture>();
  for (const l of syncedLecturesQueue) lecById.set(l.telegramMessageId, l);
  const pdfById = new Map<number, SyncedTelegramPdf>();
  for (const d of syncedPdfsQueue) pdfById.set(d.telegramMessageId, d);
  const tree: any[] = [];
  for (const c of L.courses) {
    if (c.hid) continue;
    const co: any = { id: c.id, name: c.n, code: c.code || c.n.slice(0, 3).toUpperCase(), color: c.color || 'var(--c1)', subjects: [] };
    for (const s of c.subs) {
      if (s.hid) continue;
      const so: any = { id: s.id, name: s.n, code: s.code || s.n.slice(0, 2).toUpperCase(), color: s.color || co.color, topics: [] };
      for (const t of s.tops) {
        if (t.hid) continue;
        const vids = ppOrdered(
          [...v.entries()].filter(([m, pl]) => pl.t === t && !hv.has(m)).map(([m]) => m).sort((a, b) => a - b),
          t.ord
        );
        const pdfs = ppOrdered(
          [...p.entries()].filter(([m, pl]) => pl.t === t && !hp.has(m)).map(([m]) => m).sort((a, b) => a - b),
          t.pord
        );
        for (const m of vids) { visV.add(m); orderV.set(m, ++ov); }
        for (const m of pdfs) { visP.add(m); orderP.set(m, ++op); }
        so.topics.push({
          id: t.id,
          name: t.n,
          v: vids.map((m) => { const l = lecById.get(m)!; return l.opaqueId || makeOpaqueVideoId(m); }),
          p: pdfs.map((m) => { const d = pdfById.get(m)!; return d.opaqueId || makeOpaquePdfId(m); }),
        });
      }
      co.subjects.push(so);
    }
    tree.push(co);
  }
  return { tree, visV, visP, orderV, orderP };
}

// ---------- auth ----------
function ppScryptHash(pw: string, saltB64?: string): string {
  const salt = saltB64 ? Buffer.from(saltB64, 'base64') : crypto.randomBytes(16);
  const h = crypto.scryptSync(pw, salt, 32, { N: 16384, r: 8, p: 1 });
  return `scrypt$16384$8$1$${salt.toString('base64')}$${h.toString('base64')}`;
}
function ppCheckPassword(pw: string): boolean {
  const stored = String(process.env.ADMIN_PASSWORD_HASH || readSecrets().ADMIN_PASSWORD_HASH || '');
  const parts = stored.split('$');
  if (parts.length !== 6 || parts[0] !== 'scrypt' || !pw) return false;
  const got = crypto.scryptSync(pw, Buffer.from(parts[4], 'base64'), 32, {
    N: Number(parts[1]), r: Number(parts[2]), p: Number(parts[3]),
  });
  const want = Buffer.from(parts[5], 'base64');
  return want.length === got.length && crypto.timingSafeEqual(want, got);
}
function ppSessionKey(): Buffer {
  const sec = String(process.env.ADMIN_SESSION_SECRET || readSecrets().ADMIN_SESSION_SECRET || '');
  const pwh = String(process.env.ADMIN_PASSWORD_HASH || readSecrets().ADMIN_PASSWORD_HASH || '');
  // password change ⇒ every old session dies
  return crypto.createHash('sha256').update(sec + '|' + pwh).digest();
}
function ppIssueToken(): { token: string; exp: number } {
  const exp = Date.now() + PP_SESSION_TTL_MS;
  const body = `v1.${exp}.${crypto.randomBytes(9).toString('base64url')}`;
  const sig = crypto.createHmac('sha256', ppSessionKey()).update(body).digest('base64url');
  return { token: `${body}.${sig}`, exp };
}
function ppVerifyToken(tok: string): boolean {
  const parts = String(tok || '').split('.');
  if (parts.length !== 4 || parts[0] !== 'v1') return false;
  if (!process.env.ADMIN_SESSION_SECRET && !readSecrets().ADMIN_SESSION_SECRET) return false;
  const exp = Number(parts[1]);
  if (!exp || exp < Date.now() || exp > Date.now() + PP_SESSION_TTL_MS + 60000) return false;
  const want = crypto.createHmac('sha256', ppSessionKey()).update(parts.slice(0, 3).join('.')).digest('base64url');
  return want.length === parts[3].length && crypto.timingSafeEqual(Buffer.from(want), Buffer.from(parts[3]));
}
const ppLoginFails = new Map<string, number[]>();
let ppGlobalFails: number[] = [];
function ppLoginBlocked(ip: string): number {
  const now = Date.now();
  const win = 15 * 60 * 1000;
  const arr = (ppLoginFails.get(ip) || []).filter((t) => now - t < win);
  ppLoginFails.set(ip, arr);
  ppGlobalFails = ppGlobalFails.filter((t) => now - t < win);
  if (arr.length >= 5) return Math.ceil((arr[0] + win - now) / 1000);
  if (ppGlobalFails.length >= 40) return Math.ceil((ppGlobalFails[0] + win - now) / 1000);
  return 0;
}
function ppAdminOriginOk(req: express.Request): boolean {
  const origin = String(req.headers.origin || '');
  if (!origin || PP_ADMIN_ORIGINS.has(origin)) return true;
  try { const o = new URL(origin); return o.origin===origin && o.host===req.get('host') && o.protocol===req.protocol+':'; } catch { return false; }
}
function ppRequireAdmin(req: express.Request, res: express.Response): boolean {
  res.setHeader('Cache-Control', 'no-store');
  if (!ppAdminOriginOk(req)) {
    res.status(403).json({ ok: false, error: 'origin not allowed' });
    return false;
  }
  // hub-v16 SSO: pp_admin cookie सिर्फ़ admin hosts पर मान्य; user-facing hosts पर bearer ही
  // hub-v18.1: Bearer verify fail ho to admin host पर SSO cookie try hoti hai (stale stored token session ko nahi maarta)
  const who = ppanWho(req, pp2AdminHostScope(String(req.headers.host || '')) !== null);
  if (!who) {
    res.status(401).json({ ok: false, error: 'login required' });
    return false;
  }
  return ppanGate(req, res, who);
}
function ppRequireOwner(req: any, res: any): boolean {
  if (!ppRequireAdmin(req,res)) return false;
  if (req.ppAdmin?.role!=='owner') { res.status(403).json({ok:false,error:'Owner access required'}); return false; }
  return true;
}
const ppAudit: Array<{ at: string; op: string; ok: boolean; info?: string }> = [];
function ppLog(op: string, ok: boolean, info?: string) {
  ppAudit.push({ at: new Date().toISOString(), op, ok, info: info ? String(info).slice(0, 200) : undefined });
  if (ppAudit.length > 300) ppAudit.shift();
  try {
    fs.appendFileSync(dataPath('admin-audit.log'), JSON.stringify(ppAudit[ppAudit.length - 1]) + '\n');
  } catch { /* ignore */ }
}

// ---------- admin tree ----------
function ppAdminTree() {
  const L = ppLayout();
  const { v, p, changed } = ppPlaceAll(L);
  if (changed) ppSaveLayoutSoon();
  const hv = new Set(L.hv);
  const hp = new Set(L.hp);
  const lecById = new Map<number, SyncedTelegramLecture>();
  for (const l of syncedLecturesQueue) lecById.set(l.telegramMessageId, l);
  const pdfById = new Map<number, SyncedTelegramPdf>();
  for (const d of syncedPdfsQueue) pdfById.set(d.telegramMessageId, d);
  const banners: Record<string, string> = {};
  for (const [k, val] of courseBannersMap.entries()) banners[k] = val;
  const courses = L.courses.map((c) => ({
    id: c.id, name: c.n, code: c.code || '', color: c.color || '', hidden: Boolean(c.hid),
    banner: banners[c.n] || '',
    custom: (siteConfig.customCourses || []).some((x) => x.name === c.n),
    linked: Object.values(linkStore.channels).filter((lc) => lc.course === c.n).map((lc) => lc.title),
    subjects: c.subs.map((s) => ({
      id: s.id, name: s.n, hidden: Boolean(s.hid),
      topics: s.tops.map((t) => {
        const vids = ppOrdered([...v.entries()].filter(([, pl]) => pl.t === t).map(([m]) => m).sort((a, b) => a - b), t.ord);
        const pdfs = ppOrdered([...p.entries()].filter(([, pl]) => pl.t === t).map(([m]) => m).sort((a, b) => a - b), t.pord);
        return {
          id: t.id, name: t.n, hidden: Boolean(t.hid),
          items: [
            ...vids.map((m) => {
              const l = lecById.get(m)!;
              return { k: 'v', m, title: l.title, dur: l.duration || '', size: l.fileSize || 0, hidden: hv.has(m), raw: [l.courseId, l.subjectId, l.topicId] };
            }),
            ...pdfs.map((m) => {
              const d = pdfById.get(m)!;
              return { k: 'p', m, title: d.title, dur: '', size: d.fileSize || 0, hidden: hp.has(m), raw: [d.courseId, d.subjectId, d.topicId] };
            }),
          ],
        };
      }),
    })),
  }));
  const removed = [
    ...L.rm.map((m) => ({ k: 'v', m, title: (videoOverridesMap.get(m) || {}).title || `Video #${m}` })),
    ...L.rmp.map((m) => ({ k: 'p', m, title: (pdfOverridesMap.get(m) || {}).title || `PDF #${m}` })),
  ];
  return {
    ok: true,
    build: BUILD,
    courses,
    removed,
    defaults: { course: botState.defaultCourse, subject: botState.defaultSubject, topic: botState.defaultTopic },
    stats: { videos: syncedLecturesQueue.length, pdfs: syncedPdfsQueue.length, hidden: L.hv.length + L.hp.length, removed: L.rm.length + L.rmp.length },
    pdfEnabled: Boolean(siteConfig.pdfEnabled),
    cloudSaved: ppLastCloudSaveInfo(),
  };
}

// ---------- helpers that mutate (same storage as the bot) ----------
function ppSetVideoPath(l: SyncedTelegramLecture, upd: { title?: string; c?: string; s?: string; t?: string }) {
  const msgId = l.telegramMessageId;
  const ov = { ...(videoOverridesMap.get(msgId) || {}) } as MediaOverride;
  if (upd.title !== undefined) { ov.title = upd.title; l.title = upd.title; }
  if (upd.c !== undefined) { ov.courseId = upd.c; l.courseId = upd.c; }
  if (upd.s !== undefined) { ov.subjectId = upd.s; l.subjectId = upd.s; }
  if (upd.t !== undefined) { ov.topicId = upd.t; l.topicId = upd.t; }
  videoOverridesMap.set(msgId, ov);
}
function ppSetPdfPath(d: SyncedTelegramPdf, upd: { title?: string; c?: string; s?: string; t?: string }) {
  const msgId = d.telegramMessageId;
  const ov = { ...(pdfOverridesMap.get(msgId) || {}) } as MediaOverride;
  if (upd.title !== undefined) { ov.title = upd.title; d.title = upd.title; }
  if (upd.c !== undefined) { ov.courseId = upd.c; d.courseId = upd.c; }
  if (upd.s !== undefined) { ov.subjectId = upd.s; d.subjectId = upd.s; }
  if (upd.t !== undefined) { ov.topicId = upd.t; d.topicId = upd.t; }
  pdfOverridesMap.set(msgId, ov);
}
function ppSaveAll() {
  // local files + ONE debounced cloud push (each save schedules the same 400 ms push)
  saveVideoOverrides();
  savePdfOverrides();
  saveSyncedLecturesToDisk();
  saveSyncedPdfsToDisk();
  saveCourseBanners();
  saveSiteConfig(siteConfig);
}
function ppCleanName(x: any, max = 120): string {
  return String(x ?? '').replace(/[\u0000-\u001f]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
}
class PPErr extends Error {}
function ppErr(msg: string): never { throw new PPErr(msg); }

function ppGet(L: PPLayout, b: any): { c?: PPCourse; s?: PPSub; t?: PPTop } {
  const c = b.c ? L.courses.find((x) => x.id === b.c) : undefined;
  if (b.c && !c) ppErr('Course nahi mila (page refresh karein)');
  const s = c && b.s ? c.subs.find((x) => x.id === b.s) : undefined;
  if (b.s && !s) ppErr('Subject nahi mila (page refresh karein)');
  const t = s && b.t ? s.tops.find((x) => x.id === b.t) : undefined;
  if (b.t && !t) ppErr('Folder nahi mila (page refresh karein)');
  return { c, s, t };
}
function ppMoveInArray<T>(arr: T[], idx: number, dir: number) {
  const j = idx + dir;
  if (idx < 0 || j < 0 || j >= arr.length) return;
  const [x] = arr.splice(idx, 1);
  arr.splice(j, 0, x);
}
function ppReorderByIds<T extends { id: string }>(arr: T[], ids: string[]): T[] {
  if (!Array.isArray(ids)) ppErr('order missing');
  const byId = new Map(arr.map((x) => [x.id, x] as const));
  const out: T[] = [];
  for (const id of ids) { const x = byId.get(String(id)); if (x && !out.includes(x)) out.push(x); }
  for (const x of arr) if (!out.includes(x)) out.push(x);
  return out;
}
function ppItemsIn(pl: Map<number, PPPlace>, pred: (p: PPPlace) => boolean): number[] {
  return [...pl.entries()].filter(([, p]) => pred(p)).map(([m]) => m);
}

function ppApplyOp(b: any): string {
  const L = ppLayout();
  const placed = ppPlaceAll(L);
  const op = String(b.op || '');
  const lec = (m: number) => syncedLecturesQueue.find((l) => l.telegramMessageId === Number(m));
  const pdf = (m: number) => syncedPdfsQueue.find((d) => d.telegramMessageId === Number(m));
  const rewrite = (vids: number[], pdfs: number[], upd: { c?: string; s?: string; t?: string }, pathOf: (p: PPPlace) => { c: string; s: string; t: string }) => {
    for (const m of vids) { const l = lec(m); const p = placed.v.get(m); if (l && p) { const cur = pathOf(p); ppSetVideoPath(l, { c: upd.c ?? cur.c, s: upd.s ?? cur.s, t: upd.t ?? cur.t }); } }
    for (const m of pdfs) { const d = pdf(m); const p = placed.p.get(m); if (d && p) { const cur = pathOf(p); ppSetPdfPath(d, { c: upd.c ?? cur.c, s: upd.s ?? cur.s, t: upd.t ?? cur.t }); } }
  };
  const fullPath = (p: PPPlace) => ({ c: p.c.n, s: p.s.n, t: p.t.n });
  const ids = ppAllIds(L);
  const nameIn = (list: { n: string }[], n: string, except?: any) => list.some((x) => x !== except && x.n.trim().toLowerCase() === n.toLowerCase());
  const { c, s, t } = ppGet(L, b);

  switch (op) {
    // ----- courses -----
    case 'course.create': {
      const n = ppCleanName(b.name, 80);
      if (!n) ppErr('Course ka naam likhein');
      if (nameIn(L.courses, n)) ppErr('Is naam ka course pehle se hai');
      const code = ppCleanName(b.code, 6) || n.replace(/[^A-Za-z0-9]/g, '').slice(0, 3).toUpperCase() || 'CRS';
      const nc: PPCourse = { id: ppUniqueId('c_', n, ids), n, code, color: 'var(--c' + ((L.courses.length % 6) + 1) + ')', subs: [] };
      L.courses.push(nc);
      if (!(siteConfig.customCourses || []).some((x) => x.name.toLowerCase() === n.toLowerCase())) {
        siteConfig.customCourses.push({ id: nc.id, name: n, code, color: nc.color! });
      }
      return `Course "${n}" bana`;
    }
    case 'course.rename': {
      if (!c) ppErr('course?');
      const n = ppCleanName(b.name, 80);
      if (!n) ppErr('Naya naam likhein');
      if (nameIn(L.courses, n, c)) ppErr('Is naam ka course pehle se hai');
      const old = c.n;
      rewrite(ppItemsIn(placed.v, (p) => p.c === c), ppItemsIn(placed.p, (p) => p.c === c), { c: n }, fullPath);
      c.n = n;
      if (b.code !== undefined) c.code = ppCleanName(b.code, 6) || c.code;
      for (const cc of siteConfig.customCourses || []) if (cc.name === old) { cc.name = n; if (b.code !== undefined) cc.code = c.code || cc.code; }
      if (courseBannersMap.has(old)) { courseBannersMap.set(n, courseBannersMap.get(old)!); courseBannersMap.delete(old); }
      for (const lc of Object.values(linkStore.channels)) if (lc.course === old) lc.course = n;
      saveLinkStore();
      if (botState.defaultCourse === old) botState.defaultCourse = n;
      return `Course "${old}" → "${n}"`;
    }
    case 'course.reorder': { L.courses = ppReorderByIds(L.courses, b.order); return 'Courses ka order save'; }
    case 'course.hide': { if (!c) ppErr('course?'); c.hid = b.hidden ? 1 : undefined; return b.hidden ? `"${c.n}" site se chhupaya` : `"${c.n}" site pe dikhega`; }
    case 'course.banner': {
      if (!c) ppErr('course?');
      const url = String(b.url || '').trim();
      if (!url) { courseBannersMap.delete(c.n); return 'Banner hataya'; }
      if (!/^https:\/\/[^\s"'<>]{4,500}$/.test(url) && !/^\/api\/media\/(upload|asset)\/[A-Za-z0-9_.-]{4,80}$/.test(url)) ppErr('Banner ke liye https:// image link ya upload chahiye');
      courseBannersMap.set(c.n, url);
      return `"${c.n}" ka banner set`;
    }
    case 'course.delete': {
      if (!c) ppErr('course?');
      const vids = ppItemsIn(placed.v, (p) => p.c === c);
      const pdfs = ppItemsIn(placed.p, (p) => p.c === c);
      if ((vids.length || pdfs.length) && b.confirm !== 'REMOVE') ppErr(`Is course me ${vids.length + pdfs.length} item hain — pehle confirm karein`);
      ppRemoveItems(L, vids, pdfs);
      L.courses = L.courses.filter((x) => x !== c);
      siteConfig.customCourses = (siteConfig.customCourses || []).filter((x) => x.name !== c.n);
      courseBannersMap.delete(c.n);
      for (const [lid, lc] of Object.entries(linkStore.channels)) if (lc.course === c.n) delete linkStore.channels[lid];
      saveLinkStore();
      return `Course "${c.n}" hataya (${vids.length + pdfs.length} item site se hate, Telegram me safe)`;
    }
    // ----- subjects -----
    case 'subject.create': {
      if (!c) ppErr('course?');
      const n = ppCleanName(b.name, 80);
      if (!n) ppErr('Subject ka naam likhein');
      if (nameIn(c.subs, n)) ppErr('Is naam ka subject pehle se hai');
      c.subs.push({ id: ppUniqueId('s_', n, ids), n, code: n.slice(0, 2).toUpperCase(), color: c.color, tops: [] });
      return `Subject "${n}" bana`;
    }
    case 'subject.rename': {
      if (!s || !c) ppErr('subject?');
      const n = ppCleanName(b.name, 80);
      if (!n) ppErr('Naya naam likhein');
      if (nameIn(c.subs, n, s)) ppErr('Is naam ka subject pehle se hai');
      rewrite(ppItemsIn(placed.v, (p) => p.s === s), ppItemsIn(placed.p, (p) => p.s === s), { s: n }, fullPath);
      const old = s.n;
      s.n = n;
      s.code = n.slice(0, 2).toUpperCase();
      if (botState.defaultCourse === c.n && botState.defaultSubject === old) botState.defaultSubject = n;
      return `Subject "${old}" → "${n}"`;
    }
    case 'subject.reorder': { if (!c) ppErr('course?'); c.subs = ppReorderByIds(c.subs, b.order); return 'Subjects ka order save'; }
    case 'subject.hide': { if (!s) ppErr('subject?'); s.hid = b.hidden ? 1 : undefined; return b.hidden ? `"${s.n}" chhupaya` : `"${s.n}" dikhega`; }
    case 'subject.move': {
      if (!s || !c) ppErr('subject?');
      const to = L.courses.find((x) => x.id === b.to);
      if (!to) ppErr('Target course chunein');
      if (to === c) return 'Wahi course hai';
      if (nameIn(to.subs, s.n)) ppErr(`"${to.n}" me "${s.n}" naam ka subject pehle se hai — pehle rename karein`);
      rewrite(ppItemsIn(placed.v, (p) => p.s === s), ppItemsIn(placed.p, (p) => p.s === s), { c: to.n }, fullPath);
      c.subs = c.subs.filter((x) => x !== s);
      to.subs.push(s);
      return `"${s.n}" → ${to.n}`;
    }
    case 'subject.delete': {
      if (!s || !c) ppErr('subject?');
      const vids = ppItemsIn(placed.v, (p) => p.s === s);
      const pdfs = ppItemsIn(placed.p, (p) => p.s === s);
      if ((vids.length || pdfs.length) && b.confirm !== 'REMOVE') ppErr(`Is subject me ${vids.length + pdfs.length} item hain — pehle confirm karein`);
      ppRemoveItems(L, vids, pdfs);
      c.subs = c.subs.filter((x) => x !== s);
      return `Subject "${s.n}" hataya`;
    }
    // ----- topics (folders) -----
    case 'topic.create': {
      if (!s) ppErr('subject?');
      const n = ppCleanName(b.name, 100);
      if (!n) ppErr('Folder ka naam likhein');
      if (nameIn(s.tops, n)) ppErr('Is naam ka folder pehle se hai');
      s.tops.push({ id: ppUniqueId('t_', n, ids), n });
      return `Folder "${n}" bana`;
    }
    case 'topic.rename': {
      if (!t || !s || !c) ppErr('folder?');
      const n = ppCleanName(b.name, 100);
      if (!n) ppErr('Naya naam likhein');
      if (nameIn(s.tops, n, t)) ppErr('Is naam ka folder pehle se hai');
      rewrite(ppItemsIn(placed.v, (p) => p.t === t), ppItemsIn(placed.p, (p) => p.t === t), { t: n }, fullPath);
      const old = t.n;
      t.n = n;
      if (botState.defaultCourse === c.n && botState.defaultSubject === s.n && botState.defaultTopic === old) botState.defaultTopic = n;
      return `Folder "${old}" → "${n}"`;
    }
    case 'topic.reorder': { if (!s) ppErr('subject?'); s.tops = ppReorderByIds(s.tops, b.order); return 'Folders ka order save'; }
    case 'topic.hide': { if (!t) ppErr('folder?'); t.hid = b.hidden ? 1 : undefined; return b.hidden ? `"${t.n}" chhupaya` : `"${t.n}" dikhega`; }
    case 'topic.move': {
      if (!t || !s) ppErr('folder?');
      const toC = L.courses.find((x) => x.id === b.toC);
      const toS = toC?.subs.find((x) => x.id === b.toS);
      if (!toC || !toS) ppErr('Target subject chunein');
      if (toS === s) return 'Wahi subject hai';
      if (nameIn(toS.tops, t.n)) ppErr(`"${toS.n}" me "${t.n}" naam ka folder pehle se hai — pehle rename karein`);
      rewrite(ppItemsIn(placed.v, (p) => p.t === t), ppItemsIn(placed.p, (p) => p.t === t), { c: toC.n, s: toS.n }, fullPath);
      s.tops = s.tops.filter((x) => x !== t);
      toS.tops.push(t);
      return `"${t.n}" → ${toC.n} › ${toS.n}`;
    }
    case 'topic.delete': {
      if (!t || !s) ppErr('folder?');
      const vids = ppItemsIn(placed.v, (p) => p.t === t);
      const pdfs = ppItemsIn(placed.p, (p) => p.t === t);
      if ((vids.length || pdfs.length) && b.confirm !== 'REMOVE') ppErr(`Is folder me ${vids.length + pdfs.length} item hain — pehle confirm karein`);
      ppRemoveItems(L, vids, pdfs);
      s.tops = s.tops.filter((x) => x !== t);
      return `Folder "${t.n}" hataya`;
    }
    case 'topic.order': {
      if (!t) ppErr('folder?');
      const vo = (Array.isArray(b.v) ? b.v : []).map(Number).filter((m: number) => placed.v.get(m)?.t === t);
      const po = (Array.isArray(b.p) ? b.p : []).map(Number).filter((m: number) => placed.p.get(m)?.t === t);
      t.ord = vo.length ? vo : undefined;
      t.pord = po.length ? po : undefined;
      return 'Videos ka order save';
    }
    // ----- items -----
    case 'item.move': {
      const toC = L.courses.find((x) => x.id === b.toC);
      const toS = toC?.subs.find((x) => x.id === b.toS);
      const toT = toS?.tops.find((x) => x.id === b.toT);
      if (!toC || !toS || !toT) ppErr('Target folder chunein');
      const items: Array<{ k: string; m: number }> = Array.isArray(b.items) ? b.items : [];
      if (!items.length) ppErr('Koi video/PDF chunein');
      let n = 0;
      for (const it of items) {
        if (it.k === 'p') { const d = pdf(it.m); if (d) { ppSetPdfPath(d, { c: toC.n, s: toS.n, t: toT.n }); if (toT.pord) toT.pord.push(d.telegramMessageId); n++; } }
        else { const l = lec(it.m); if (l) { ppSetVideoPath(l, { c: toC.n, s: toS.n, t: toT.n }); if (toT.ord) toT.ord.push(l.telegramMessageId); n++; } }
      }
      if (!n) ppErr('Item nahi mila (refresh karein)');
      return `${n} item → ${toC.n} › ${toS.n} › ${toT.n}`;
    }
    case 'item.rename': {
      const title = ppCleanName(b.title, 200);
      if (!title) ppErr('Title likhein');
      if (b.k === 'p') { const d = pdf(b.m); if (!d) ppErr('PDF nahi mili'); ppSetPdfPath(d, { title }); }
      else { const l = lec(b.m); if (!l) ppErr('Video nahi mili'); ppSetVideoPath(l, { title }); }
      return `Naam badla: ${title}`;
    }
    case 'item.hide': {
      const items: Array<{ k: string; m: number }> = Array.isArray(b.items) ? b.items : [];
      for (const it of items) {
        const arr = it.k === 'p' ? L.hp : L.hv;
        const m = Number(it.m);
        const i = arr.indexOf(m);
        if (b.hidden && i < 0) arr.push(m);
        if (!b.hidden && i >= 0) arr.splice(i, 1);
      }
      return b.hidden ? `${items.length} item chhupaye` : `${items.length} item dikhenge`;
    }
    case 'item.remove': {
      const items: Array<{ k: string; m: number }> = Array.isArray(b.items) ? b.items : [];
      ppRemoveItems(L, items.filter((x) => x.k !== 'p').map((x) => Number(x.m)), items.filter((x) => x.k === 'p').map((x) => Number(x.m)));
      return `${items.length} item site se hataye (Telegram me safe; "Removed" se wapas la sakte hain)`;
    }
    case 'item.restore': {
      const m = Number(b.m);
      if (b.k === 'p') L.rmp = L.rmp.filter((x) => x !== m);
      else L.rm = L.rm.filter((x) => x !== m);
      lastChannelSyncTime = 0;
      setTimeout(() => { syncChannelStateWithTelegram(true, [m]).catch(() => {}); }, 50);
      return 'Wapas la rahe hain (10–30 sec me dikhega)';
    }
    default:
      ppErr('unknown op: ' + op);
  }
}

/** Remove from the SITE only: drops from the queues and remembers the id so the channel re-sync never re-adds it. */
function ppRemoveItems(L: PPLayout, vids: number[], pdfs: number[]) {
  for (const m of vids) {
    if (!L.rm.includes(m)) L.rm.push(m);
    const l = syncedLecturesQueue.find((x) => x.telegramMessageId === m);
    if (l) {
      const ov = { ...(videoOverridesMap.get(m) || {}) } as MediaOverride;
      if (!ov.title) ov.title = l.title;
      videoOverridesMap.set(m, ov); // keep the title for the Removed list + a restore
    }
    clearRamChunksForMessage(m);
  }
  for (const m of pdfs) {
    if (!L.rmp.includes(m)) L.rmp.push(m);
    const d = syncedPdfsQueue.find((x) => x.telegramMessageId === m);
    if (d) {
      const ov = { ...(pdfOverridesMap.get(m) || {}) } as MediaOverride;
      if (!ov.title) ov.title = d.title;
      pdfOverridesMap.set(m, ov);
    }
  }
  const rv = new Set(vids);
  const rp = new Set(pdfs);
  syncedLecturesQueue = syncedLecturesQueue.filter((l) => !rv.has(l.telegramMessageId));
  syncedPdfsQueue = syncedPdfsQueue.filter((d) => !rp.has(d.telegramMessageId));
  L.hv = L.hv.filter((m) => !rv.has(m));
  L.hp = L.hp.filter((m) => !rp.has(m));
}
function ppIsRemoved(kind: 'v' | 'p', m: number): boolean {
  const L = (siteConfig as any).adminLayout as PPLayout | undefined;
  if (!L) return false;
  return kind === 'p' ? (L.rmp || []).includes(m) : (L.rm || []).includes(m);
}

// ---------- routes ----------
app.post('/api/admin/_login_v1_retired', (_req,res) => res.status(404).end());

app.get('/api/admin/tree', (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  try {
    res.json(ppAdminTree());
  } catch (e: any) {
    res.status(500).json({ ok: false, error: String(e?.message || e) });
  }
});

let ppOpChain: Promise<any> = Promise.resolve();
app.post('/api/admin/op', (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  const b = req.body || {};
  ppOpChain = ppOpChain
    .catch(() => {})
    .then(async () => {
      try {
        const msg = ppApplyOp(b);
        ppSaveAll();
        await ppFlushCloud();
        ppLog(String(b.op), true, msg);
        res.json({ ok: true, message: msg, cloud: ppLastCloudSaveInfo(), tree: ppAdminTree() });
      } catch (e: any) {
        const user = e instanceof PPErr;
        ppLog(String(b.op), false, String(e?.message || e));
        res.status(user ? 400 : 500).json({ ok: false, error: user ? e.message : 'Server error: ' + String(e?.message || e).slice(0, 200) });
      }
    });
});

// Hard delete from Telegram too — only with the typed confirmation word.
app.post('/api/admin/delete-telegram', (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  const b = req.body || {};
  ppOpChain = ppOpChain
    .catch(() => {})
    .then(async () => {
      try {
        if (b.confirm !== 'DELETE') throw new PPErr('Confirm ke liye DELETE likhna zaroori hai');
        const m = Number(b.m);
        const kind = b.k === 'p' ? 'p' : 'v';
        const item: any = kind === 'p' ? syncedPdfsQueue.find((d) => d.telegramMessageId === m) : syncedLecturesQueue.find((l) => l.telegramMessageId === m);
        const L = ppLayout();
        const inRemoved = kind === 'p' ? L.rmp.includes(m) : L.rm.includes(m);
        if (!item && !inRemoved) throw new PPErr('Item nahi mila');
        const chat = item?.telegramChatId || botState.channelId;
        const okDel = await deleteTelegramMessage(botState.channelId, m);
        if (chat && chat !== botState.channelId) await deleteTelegramMessage(chat, m);
        ppRemoveItems(L, kind === 'v' ? [m] : [], kind === 'p' ? [m] : []);
        if (kind === 'p') { pdfOverridesMap.delete(m); L.rmp = L.rmp.filter((x) => x !== m); } else { videoOverridesMap.delete(m); L.rm = L.rm.filter((x) => x !== m); }
        ppSaveAll();
        await ppFlushCloud();
        ppLog('delete-telegram', true, `${kind}${m} ${okDel}`);
        res.json({ ok: true, message: okDel ? 'Telegram se bhi delete' : 'Site se hataya (Telegram delete nahi hua)', tree: ppAdminTree() });
      } catch (e: any) {
        ppLog('delete-telegram', false, String(e?.message || e));
        res.status(e instanceof PPErr ? 400 : 500).json({ ok: false, error: String(e?.message || e) });
      }
    });
});

// Banner upload: raw image body (jpeg/png/webp, ≤ 3 MB) stored on this server's disk.
app.post('/api/admin/upload', express.raw({ type: ['image/jpeg', 'image/png', 'image/webp'], limit: '3mb' }), (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  const buf: Buffer = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
  const ct = String(req.headers['content-type'] || '').split(';')[0];
  const ext = ct === 'image/png' ? 'png' : ct === 'image/webp' ? 'webp' : ct === 'image/jpeg' ? 'jpg' : '';
  const magicOk =
    (ext === 'jpg' && buf[0] === 0xff && buf[1] === 0xd8) ||
    (ext === 'png' && buf.slice(0, 4).toString('hex') === '89504e47') ||
    (ext === 'webp' && buf.slice(0, 4).toString() === 'RIFF' && buf.slice(8, 12).toString() === 'WEBP');
  if (!ext || buf.length < 100 || !magicOk) return res.status(400).json({ ok: false, error: 'Sirf JPG/PNG/WebP image (3 MB tak)' });
  const name = crypto.createHash('sha256').update(buf).digest('hex').slice(0, 24) + '.' + ext;
  try {
    fs.writeFileSync(path.join(PP_UPLOAD_DIR, name), buf);
  } catch (e: any) {
    return res.status(500).json({ ok: false, error: 'Save nahi hua: ' + String(e?.message || e) });
  }
  ppLog('upload', true, name);
  res.json({ ok: true, url: `/api/media/upload/${name}` });
});
app.get('/api/media/upload/:name', (req, res) => {
  const name = String(req.params.name || '');
  if (!/^[a-f0-9]{24}\.(jpg|png|webp)$/.test(name)) return res.status(404).end();
  const p = path.join(PP_UPLOAD_DIR, name);
  if (!fs.existsSync(p)) return res.status(404).end();
  res.setHeader('Content-Type', name.endsWith('.png') ? 'image/png' : name.endsWith('.webp') ? 'image/webp' : 'image/jpeg');
  res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
  res.setHeader('Cross-Origin-Resource-Policy', 'cross-origin');
  fs.createReadStream(p).pipe(res);
});

app.get('/api/admin/audit', (req, res) => {
  if (!ppRequireAdmin(req, res)) return;
  res.json({ ok: true, log: ppAudit.slice(-80).reverse() });
});

// Setup-key only: full layout/override export + restore (Tab's rollback/test hook; not used by the admin UI).
app.post('/api/_admin_state', (req, res) => {
  if (!setupKeyOk(req)) return res.status(404).end();
  const b = req.body || {};
  const dump = () => {
    const vo: any = {}; for (const [k, v] of videoOverridesMap.entries()) vo[k] = v;
    const po: any = {}; for (const [k, v] of pdfOverridesMap.entries()) po[k] = v;
    const bn: any = {}; for (const [k, v] of courseBannersMap.entries()) bn[k] = v;
    return {
      adminLayout: (siteConfig as any).adminLayout || null, customCourses: siteConfig.customCourses, VO: vo, PO: po, B: bn,
      L: syncedLecturesQueue.map((l) => ({ m: l.telegramMessageId, c: l.courseId, s: l.subjectId, t: l.topicId, title: l.title })),
      P: syncedPdfsQueue.map((d) => ({ m: d.telegramMessageId, c: d.courseId, s: d.subjectId, t: d.topicId, title: d.title })),
      defaults: [botState.defaultCourse, botState.defaultSubject, botState.defaultTopic],
      linked: Object.fromEntries(Object.entries(linkStore.channels).map(([k, v]) => [k, v.course])),
    };
  };
  if (b.action === 'dump') return res.json({ ok: true, state: dump(), cloud: ppLastCloudSaveInfo() });
  if (b.action === 'restore') {
    const st = b.state || {};
    ppOpChain = ppOpChain.catch(() => {}).then(async () => {
      try {
        if ('adminLayout' in st) { if (st.adminLayout) (siteConfig as any).adminLayout = st.adminLayout; else delete (siteConfig as any).adminLayout; }
        if (Array.isArray(st.customCourses)) siteConfig.customCourses = st.customCourses;
        if (st.VO) { videoOverridesMap.clear(); for (const [k, v] of Object.entries(st.VO)) videoOverridesMap.set(Number(k), v as any); }
        if (st.PO) { pdfOverridesMap.clear(); for (const [k, v] of Object.entries(st.PO)) pdfOverridesMap.set(Number(k), v as any); }
        if (st.B) { courseBannersMap.clear(); for (const [k, v] of Object.entries(st.B)) courseBannersMap.set(k, String(v)); }
        if (Array.isArray(st.L)) {
          for (const x of st.L) {
            const l = syncedLecturesQueue.find((q) => q.telegramMessageId === Number(x.m));
            if (l) { l.courseId = x.c; l.subjectId = x.s; l.topicId = x.t; l.title = x.title; }
          }
        }
        if (Array.isArray(st.P)) {
          for (const x of st.P) {
            const d = syncedPdfsQueue.find((q) => q.telegramMessageId === Number(x.m));
            if (d) { d.courseId = x.c; d.subjectId = x.s; d.topicId = x.t; d.title = x.title; }
          }
        }
        if (Array.isArray(st.defaults)) [botState.defaultCourse, botState.defaultSubject, botState.defaultTopic] = st.defaults;
        if (st.linked) { for (const [k, course] of Object.entries(st.linked)) if (linkStore.channels[k]) linkStore.channels[k].course = String(course); saveLinkStore(); }
        lastChannelSyncTime = 0;
        ppSaveAll();
        await ppFlushCloud();
        res.json({ ok: true, state: dump(), cloud: ppLastCloudSaveInfo() });
      } catch (e: any) {
        res.status(500).json({ ok: false, error: String(e?.message || e) });
      }
    });
    return;
  }
  res.status(400).json({ ok: false });
});
/* ===================== /WEB ADMIN PANEL API ===================== */

// 5. Public Sanitized Catalog Endpoint (Zero Telegram / DB Leak!)
// Always-on host: the catalog is answered from memory. The pinned cloud state is re-read
// at most every 15 s in the background and the channel is re-synced by the polling loop's
// background timer — never per visitor request.
let lastBgCloudPull = 0;
function catalogHandler(_req: express.Request, res: express.Response) {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, private');
  if (Date.now() - lastBgCloudPull > 15000) {
    lastBgCloudPull = Date.now();
    ensureCloudStateReady().catch(() => {});
  }
  res.json(buildSanitizedPublicCatalog());
}
app.get('/api/catalog', catalogHandler);
app.get('/api/telegram/status', catalogHandler);

// 6. Telegram Bot Webhook Endpoint (Protected by Secret Token + Owner/Admin Check)
app.post('/api/telegram/webhook', async (req, res) => {
  if (!telegramEnabled() || process.env.TELEGRAM_POLLING_MODE !== 'webhook') return res.status(404).json({ok:false});
  if (!clusterIsLeader()) return res.status(503).json({ ok: false, error: 'read_replica' }); // Telegram retries
  const expected = process.env.TELEGRAM_WEBHOOK_SECRET || '';
  const input = String(req.headers['x-telegram-bot-api-secret-token'] || '');
  if (!expected || !input || !crypto.timingSafeEqual(crypto.createHash('sha256').update(expected).digest(),crypto.createHash('sha256').update(input).digest())) {
    return res.status(403).json({ok:false,error:'Forbidden'});
  }
  await pp2HandleUpdate(req.body || {});
  return res.json({ok:true});
});

// Helper endpoint to register Vercel Webhook with secret_token automatically
app.post('/api/telegram/register-webhook', async (req, res) => {
  // Unauthenticated in the original: anyone could point the bot's webhook at their own URL.
  if (!setupKeyOk(req)) return res.status(404).end();
  if (!botState.botToken) {
    return res.status(400).json({ ok: false, error: 'TELEGRAM_BOT_TOKEN not configured' });
  }
  const host = req.headers['x-forwarded-host'] || req.headers.host || '';
  const proto = req.headers['x-forwarded-proto'] || 'https';
  const webhookUrl = req.body?.url || `${proto}://${host}/api/telegram/webhook`;
  const secretToken = getWebhookSecretToken();

  try {
    const r = await fetch(`${TELEGRAM_LOCAL_API_ROOT}/bot${botState.botToken}/setWebhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        url: webhookUrl,
        secret_token: secretToken,
        allowed_updates: ['message', 'channel_post', 'edited_channel_post', 'callback_query', 'my_chat_member'],
      }),
    });
    const d = await r.json();
    res.json({ ok: Boolean(d?.ok), webhookUrl, result: d });
  } catch (err: any) {
    res.status(500).json({ ok: false, error: err?.message || 'Webhook setup failed' });
  }
});

async function startServer() {
  if (process.env.NODE_ENV !== 'production') {
    const vitePkg = 'vi' + 'te';
    const { createServer: createViteServer } = await import(vitePkg);
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.join(process.cwd(), 'dist');
    const adminPath = path.join(process.cwd(), 'dist-admin');
    // hub-v16: admin सिर्फ़ admin hosts पर (ADMIN_BASE_DOMAIN bare + ADMIN_HOSTS list — pp2 adminHostScope)।
    // दोनों env खाली → पुराना behavior (admin हर host पर)। अन्य hosts पर /admin normal user app में गिरता है।
    const adminHostReq = (req: any) => pp2AdminHostScope(String(req.headers.host || '')) !== null;
    const adminOnly = (mw: any) => (req: any, res: any, next: any) => (adminHostReq(req) ? mw(req, res, next) : next());
    app.get('/', (req: any, res: any, next: any) => { if (pp2AdminConfigured() && adminHostReq(req)) return res.redirect(302, '/admin'); next(); });
    app.use('/admin', adminOnly(express.static(adminPath,{maxAge:0,index:'index.html'})));
    // hub-v12: a hub's own admin panel at /admin/hub/<slug> (same SPA; it reads the slug from the path)
    app.use('/admin/hub', adminOnly(express.static(adminPath, { maxAge: 0, index: false })));
    app.get('/admin/hub/:slug([a-z0-9-]{1,31})', (req: any, res: any, next: any) => { if (!adminHostReq(req)) return next(); res.setHeader('Cache-Control', 'no-cache'); res.sendFile(path.join(adminPath, 'index.html')); });
    app.use(
      '/assets',
      express.static(path.join(distPath, 'assets'), { immutable: true, maxAge: '365d', fallthrough: false })
    );
    app.use(express.static(distPath, { maxAge: 0, index: false }));
    app.get('*', (req, res) => {
      if (req.path.startsWith('/api/')) return res.status(404).json({ ok: false });
      const hubTo = pp2RootRedirect(req);
      if (hubTo) return res.redirect(302, hubTo);
      res.setHeader('Cache-Control', 'no-cache');
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  const server = app.listen(PORT, '0.0.0.0', () => {
    PP_BOOT_MS = Math.round(process.uptime() * 1000);
    console.log(`Rojgar Bull Server listening on http://0.0.0.0:${PORT} after ${PP_BOOT_MS} ms`);
  });
  server.keepAliveTimeout = 65_000; // longer than the proxy's idle timeout
  server.headersTimeout = 66_000;
  server.requestTimeout = 30_000; // time to RECEIVE a request (streams themselves are not limited by this)
  (server as any).maxConnections = Number(process.env.PP_MAX_CONN) || 20000;
  // Never warm the media cache against real Telegram from a preview deployment.
  // Boot warm-up (hub-v6): a restart must not leave a cold window. MTProto can take minutes to reconnect after boot, so
  // success is measured (head chunk pinned in RAM), not assumed. Loop (bounded, 12 min): wait for the catalog, wait for a
  // connected MTProto client, warm the newest N lectures 3 at a time, then retry the ones that did not stick every 20 s.
  if (telegramEnabled()) {
    const sleep = (ms: number) => new Promise((ok) => setTimeout(ok, ms));
    const isWarm = (lec: any) => pinnedHeadTailChunks.has(`${Number(lec?.telegramMessageId)}:0`);
    const want = ppBootWarmCount(process.env, os.cpus()?.length || 1);
    const bootWarm = async () => {
      const deadline = Date.now() + 12 * 60_000;
      let lastLog = '';
      try {
        while (Date.now() < deadline) {
          const ids = pp2NewestVideoIds(want);
          const lecs = ids.map((id) => findLectureByOpaqueOrId(id)).filter((l: any) => l?.telegramMessageId);
          if (!lecs.length) { await sleep(15_000); continue; }
          const cl: any = await withTimeout(getMtprotoClient(), 20_000, 'boot warm client').catch(() => null);
          if (!cl || cl.connected === false) { await sleep(10_000); continue; }
          let todo = lecs.filter((l: any) => !isWarm(l));
          for (let k = 0; k < todo.length; k += 3) {
            if (overloaded('stream')) break;
            await Promise.all(todo.slice(k, k + 3).map(async (l: any) => {
              prewarmedMessagesSet.delete(Number(l.telegramMessageId)); ppWarming.delete(Number(l.telegramMessageId));
              await withTimeout(ppWarmLecture(l), 60000, 'startup warm').catch(() => null);
            }));
          }
          const warm = lecs.filter(isWarm).length;
          const msg = `${warm}/${lecs.length}`;
          if (msg !== lastLog) { console.log(`[warm] boot: ${msg} newest lectures warm`); lastLog = msg; }
          if (warm >= Math.ceil(lecs.length * 0.9)) return;
          await sleep(20_000);
        }
        console.log(`[warm] boot: gave up after 12 min (${lastLog})`);
      } catch (e: any) {
        console.error('[warm] error', e?.message || e);
      }
    };
    if (want > 0) setTimeout(() => { void bootWarm(); }, 8_000).unref?.();
  }
}

if (!process.env.VERCEL) {
  startServer();
}
export default app;
