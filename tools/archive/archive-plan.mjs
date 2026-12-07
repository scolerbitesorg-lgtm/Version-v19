#!/usr/bin/env node
/**
 * Rojgar Bull — Permission-Respecting Owned-Channel Archive Planner (Node 22+)
 *
 * Offline, read-only dry-run helper for Telegram Desktop's official JSON export
 * (`result.json` + exported video files) from a channel owned by the operator.
 *
 * Security & policy guarantees:
 * - Zero network calls, zero Telegram API calls, zero credentials read or logged.
 * - Zero file payload reads (stat/realpath metadata checks only).
 * - Strict path-traversal and symlink containment under the export root directory.
 * - Never auto-publishes; produces a reviewable dry-run plan and safe owner-only
 *   Main Bot DM forward/upload instructions where every video arrives STAGED.
 */

import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

// Kept in sync with backend video-ingest.ts & pp3.ts
export const VIDEO_EXT_RE = /\.(mp4|mkv|ts|m2ts|mpeg|mpg|m4v|webm|mov|avi|flv|3gp|ogv)$/i;
export const TRANSPORT_STREAM_EXT_RE = /\.(ts|m2ts)$/i;
export const EXCLUDED_MEDIA_TYPES = new Set([
  'animation',
  'video_message',
  'voice_message',
  'audio_file',
  'sticker',
  'contact',
  'location',
  'poll',
]);
export const MAX_BATCH_SIZE = 40; // Matches pp3.ts BATCH_CAP
export const DEFAULT_MAX_JSON_BYTES = 50 * 1024 * 1024; // 50 MiB cap for result.json
export const DEFAULT_MAX_MESSAGES = 200_000;
export const BOT_API_UPLOAD_MIB = 50;
export const TELEGRAM_STANDARD_UPLOAD_MIB = 2000;

const PLACEHOLDER_RE = /^\((File not included|File exceeds maximum size)\b/i;

function sanitizeLine(value, maxLen) {
  if (typeof value !== 'string') return '';
  return value
    .replace(/[\u0000-\u001f\u007f]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, maxLen);
}

function sanitizeCaption(value, maxLen = 1200) {
  if (typeof value !== 'string') return '';
  return value
    .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '')
    .trim()
    .slice(0, maxLen);
}

function positiveInt(value) {
  const n = typeof value === 'string' && /^\d+$/.test(value.trim()) ? Number(value.trim()) : value;
  return typeof n === 'number' && Number.isSafeInteger(n) && n > 0 ? n : 0;
}

function nonNegativeNumber(value) {
  const n = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(n) && n >= 0 ? n : 0;
}

/**
 * Flatten Telegram Desktop's `text` field (string or array of strings / entity objects).
 */
export function extractCaptionText(textField) {
  if (typeof textField === 'string') return sanitizeCaption(textField);
  if (!Array.isArray(textField)) return '';
  let out = '';
  for (const part of textField) {
    if (typeof part === 'string') {
      out += part;
    } else if (part && typeof part === 'object' && typeof part.text === 'string') {
      out += part.text;
    }
    if (out.length >= 1600) break;
  }
  return sanitizeCaption(out, 1200);
}

/**
 * Parse Course/Subject/Topic/Title lines using the same convention as video-ingest.ts.
 */
export function parseMetadata(caption, fileName, messageId) {
  const parts = {};
  for (const line of caption.split(/\r?\n/)) {
    const m = /^(course|subject|topic|title)\s*:\s*(.+)$/i.exec(line.trim());
    if (m) parts[m[1].toLowerCase()] = sanitizeLine(m[2], 140);
  }
  const firstMeaningful = caption
    .split(/\r?\n/)
    .map((s) => sanitizeLine(s, 140))
    .find((s) => s && !/^(course|subject|topic|title)\s*:/i.test(s) && !/^#\s*\d+(?:[ /]\d+)?$/.test(s));

  const baseName = sanitizeLine(path.posix.basename(fileName || ''), 200);
  const cleanName = sanitizeLine(baseName.replace(VIDEO_EXT_RE, '').replace(/_/g, ' '), 140);
  const title = parts.title || firstMeaningful || cleanName || `Video ${messageId}`;

  return {
    title,
    course: parts.course || '',
    subject: parts.subject || '',
    topic: parts.topic || '',
  };
}

/**
 * Build a ready-to-paste structured caption for owner DM upload when metadata exists.
 */
export function buildSuggestedCaption(meta, originalCaption) {
  const lines = [];
  if (meta.course) lines.push(`Course: ${meta.course}`);
  if (meta.subject) lines.push(`Subject: ${meta.subject}`);
  if (meta.topic) lines.push(`Topic: ${meta.topic}`);
  if (meta.title) lines.push(`Title: ${meta.title}`);
  if (lines.length > 0 && (meta.course || meta.subject || meta.topic)) {
    return lines.join('\n');
  }
  return originalCaption ? originalCaption.slice(0, 400) : meta.title;
}

/**
 * Strictly verify that a relative path stays inside `realRoot` without traversal or symlink escape.
 * Does NOT read file contents — uses lstat/realpath metadata only.
 */
export function resolveContainedFile(realRoot, rawRelativePath) {
  if (typeof rawRelativePath !== 'string') {
    return { ok: false, reason: 'path_traversal_or_invalid_path', detail: 'File path is not a string' };
  }
  const trimmed = rawRelativePath.trim();
  if (!trimmed) {
    return { ok: false, reason: 'export_file_not_included', detail: 'Empty file path in export JSON' };
  }
  if (PLACEHOLDER_RE.test(trimmed)) {
    return { ok: false, reason: 'export_file_not_included', detail: trimmed };
  }
  if (
    trimmed.includes('\0') ||
    /[\u0000-\u001f\u007f]/.test(trimmed) ||
    trimmed.includes('\\') ||
    path.isAbsolute(trimmed) ||
    /^[a-zA-Z]:/.test(trimmed)
  ) {
    return { ok: false, reason: 'path_traversal_or_invalid_path', detail: 'Absolute, control-char, or backslash path rejected' };
  }

  const segments = trimmed.split('/');
  if (segments.some((seg) => seg === '' || seg === '.' || seg === '..')) {
    return { ok: false, reason: 'path_traversal_or_invalid_path', detail: 'Dot or empty path segment rejected' };
  }

  const normalizedRel = path.posix.join(...segments);
  const candidate = path.resolve(realRoot, normalizedRel);
  const rootPrefix = realRoot.endsWith(path.sep) ? realRoot : realRoot + path.sep;
  if (!candidate.startsWith(rootPrefix)) {
    return { ok: false, reason: 'path_traversal_or_invalid_path', detail: 'Resolved path escapes export root' };
  }

  let lstat;
  try {
    lstat = fs.lstatSync(candidate);
  } catch (err) {
    if (err && (err.code === 'ENOENT' || err.code === 'ENOTDIR')) {
      return { ok: false, reason: 'file_missing_on_disk', detail: `Missing file: ${normalizedRel}` };
    }
    return { ok: false, reason: 'file_unreadable', detail: `stat failed (${err?.code || 'error'})` };
  }

  let realTarget;
  try {
    realTarget = fs.realpathSync(candidate);
  } catch {
    return { ok: false, reason: 'symlink_escape', detail: 'Broken symlink or unresolvable path' };
  }

  if (!realTarget.startsWith(rootPrefix)) {
    return { ok: false, reason: 'symlink_escape', detail: 'Symlink points outside export root' };
  }

  let stat = lstat;
  if (lstat.isSymbolicLink()) {
    try {
      stat = fs.statSync(realTarget);
    } catch {
      return { ok: false, reason: 'symlink_escape', detail: 'Symlink target unreadable' };
    }
  }

  if (!stat.isFile()) {
    return { ok: false, reason: 'not_regular_file', detail: 'Target is not a regular file' };
  }
  if (stat.size <= 0) {
    return { ok: false, reason: 'empty_file', detail: 'File is 0 bytes on disk' };
  }

  const safeRelative = path.relative(realRoot, realTarget).split(path.sep).join('/');
  return {
    ok: true,
    relativePath: safeRelative,
    sizeBytes: stat.size,
    wasSymlinkInsideRoot: lstat.isSymbolicLink(),
  };
}

function selectExportChat(parsed, requestedChatId) {
  if (Array.isArray(parsed?.messages)) {
    return {
      chatName: sanitizeLine(parsed.name || 'Owned Channel', 120),
      chatType: sanitizeLine(parsed.type || 'unknown', 60),
      chatId: parsed.id != null ? String(parsed.id) : '',
      messages: parsed.messages,
    };
  }

  const list = parsed?.chats?.list;
  if (Array.isArray(list)) {
    if (!requestedChatId) {
      const available = list.slice(0, 20).map((c) => ({
        id: c?.id != null ? String(c.id) : '',
        name: sanitizeLine(c?.name || 'Unnamed', 80),
        type: sanitizeLine(c?.type || 'unknown', 40),
        messageCount: Array.isArray(c?.messages) ? c.messages.length : 0,
      }));
      const err = new Error(
        'Multi-chat Telegram export detected. Pass --chat-id <id> to select ONLY one owned channel.'
      );
      err.code = 'MULTI_CHAT_REQUIRES_SELECTOR';
      err.availableChats = available;
      throw err;
    }
    const target = list.find((c) => c && String(c.id) === String(requestedChatId).trim());
    if (!target || !Array.isArray(target.messages)) {
      const err = new Error(`Chat id ${sanitizeLine(String(requestedChatId), 40)} not found in chats.list`);
      err.code = 'CHAT_NOT_FOUND';
      throw err;
    }
    return {
      chatName: sanitizeLine(target.name || 'Owned Channel', 120),
      chatType: sanitizeLine(target.type || 'unknown', 60),
      chatId: String(target.id),
      messages: target.messages,
    };
  }

  const err = new Error('Invalid Telegram Desktop JSON export: expected top-level messages[] or chats.list[]');
  err.code = 'INVALID_EXPORT_FORMAT';
  throw err;
}

function classifyVideoCandidate(msg) {
  if (!msg || typeof msg !== 'object') {
    return { status: 'skip', reason: 'service_or_non_message', detail: 'Non-object entry' };
  }
  if (msg.type !== 'message') {
    return { status: 'skip', reason: 'service_or_non_message', detail: `type=${sanitizeLine(String(msg.type || 'unknown'), 40)}` };
  }
  if (msg.has_protected_content === true || msg.noforwards === true) {
    return { status: 'skip', reason: 'protected_or_restricted', detail: 'Protected/no-forward content is never imported' };
  }

  const mediaType = sanitizeLine(typeof msg.media_type === 'string' ? msg.media_type.toLowerCase() : '', 60);
  if (mediaType && EXCLUDED_MEDIA_TYPES.has(mediaType)) {
    return { status: 'skip', reason: 'excluded_media_type', detail: `Excluded media_type=${mediaType}` };
  }

  const mime = sanitizeLine(typeof msg.mime_type === 'string' ? msg.mime_type.toLowerCase().split(';')[0] : '', 100);
  const rawFile = typeof msg.file === 'string' ? msg.file.trim() : '';
  const fileName = sanitizeLine(
    typeof msg.file_name === 'string' && msg.file_name.trim()
      ? msg.file_name
      : rawFile && !PLACEHOLDER_RE.test(rawFile)
        ? path.posix.basename(rawFile.replace(/\\/g, '/'))
        : '',
    200
  );

  const isExplicitVideo = mediaType === 'video_file';
  const isVideoMime = mime.startsWith('video/') || mime === 'application/mp2t';
  const isVideoExt = Boolean(fileName && VIDEO_EXT_RE.test(fileName));

  if (!isExplicitVideo && !isVideoMime && !isVideoExt) {
    return { status: 'skip', reason: 'not_video_media', detail: mediaType ? `media_type=${mediaType}` : 'No video media' };
  }

  const isTransportStream =
    TRANSPORT_STREAM_EXT_RE.test(fileName) || mime === 'video/mp2t' || mime === 'application/mp2t';

  return {
    status: 'candidate',
    mediaType: mediaType || 'document',
    mime: isTransportStream ? 'video/mp2t' : isVideoMime ? mime : '',
    fileName,
    rawFile,
    isDocument: !isExplicitVideo,
    isTransportStream,
  };
}

/**
 * Plan offline archive ingestion from a Telegram Desktop export directory.
 * Always dry-run & read-only.
 */
export function planTelegramExport(exportDir, options = {}) {
  const maxJsonBytes = positiveInt(options.maxJsonBytes) || DEFAULT_MAX_JSON_BYTES;
  const maxMessages = positiveInt(options.maxMessages) || DEFAULT_MAX_MESSAGES;
  const batchSize = Math.min(MAX_BATCH_SIZE, Math.max(1, positiveInt(options.batchSize) || MAX_BATCH_SIZE));
  const limit = positiveInt(options.limit) || 0;
  const requestedChatId = options.chatId != null ? String(options.chatId).trim() : '';

  if (!exportDir || typeof exportDir !== 'string') {
    throw new Error('exportDir is required');
  }

  let realRoot;
  try {
    realRoot = fs.realpathSync(exportDir);
  } catch {
    throw new Error('Export directory does not exist or cannot be accessed');
  }
  const rootStat = fs.statSync(realRoot);
  if (!rootStat.isDirectory()) {
    throw new Error('Export path must be a directory containing result.json');
  }

  const jsonCheck = resolveContainedFile(realRoot, 'result.json');
  if (!jsonCheck.ok) {
    throw new Error(`Cannot read result.json safely inside export root: ${jsonCheck.reason} (${jsonCheck.detail})`);
  }
  if (jsonCheck.sizeBytes > maxJsonBytes) {
    throw new Error(`result.json exceeds safety bound (${jsonCheck.sizeBytes} > ${maxJsonBytes} bytes)`);
  }

  let parsed;
  try {
    const rawJson = fs.readFileSync(path.join(realRoot, jsonCheck.relativePath), 'utf8');
    parsed = JSON.parse(rawJson);
  } catch (err) {
    throw new Error(`Failed to parse result.json: ${err?.message || 'invalid JSON'}`);
  }

  const chat = selectExportChat(parsed, requestedChatId);
  if (chat.messages.length > maxMessages) {
    throw new Error(`Export message count (${chat.messages.length}) exceeds safety cap (${maxMessages})`);
  }

  const eligible = [];
  const skipped = [];
  const skipCounts = {};
  const seenMessageIds = new Set();
  const seenFilePaths = new Set();

  let metadataOnlyVideoCount = 0;
  let overBotApi50MiBCount = 0;
  let overStandard2GiBCount = 0;
  let durationReviewCount = 0;
  let transportStreamCount = 0;
  let truncatedByLimit = false;

  const recordSkip = (messageId, reason, detail) => {
    skipCounts[reason] = (skipCounts[reason] || 0) + 1;
    skipped.push({ messageId, reason, detail: sanitizeLine(detail, 220) });
  };

  for (const msg of chat.messages) {
    const messageId = positiveInt(msg?.id);
    const classified = classifyVideoCandidate(msg);

    if (classified.status === 'skip') {
      recordSkip(messageId, classified.reason, classified.detail);
      continue;
    }

    if (!messageId) {
      recordSkip(0, 'invalid_message_id', 'Missing positive integer message id');
      continue;
    }

    if (seenMessageIds.has(messageId)) {
      recordSkip(messageId, 'duplicate_message_id', `Duplicate message id ${messageId}`);
      continue;
    }
    seenMessageIds.add(messageId);

    const fileCheck = resolveContainedFile(realRoot, classified.rawFile);
    if (!fileCheck.ok) {
      if (fileCheck.reason === 'export_file_not_included') {
        metadataOnlyVideoCount += 1;
      }
      recordSkip(messageId, fileCheck.reason, fileCheck.detail);
      continue;
    }

    if (seenFilePaths.has(fileCheck.relativePath)) {
      recordSkip(messageId, 'duplicate_file_path', `Duplicate file path: ${fileCheck.relativePath}`);
      continue;
    }
    seenFilePaths.add(fileCheck.relativePath);

    if (limit > 0 && eligible.length >= limit) {
      truncatedByLimit = true;
      recordSkip(messageId, 'limit_reached', `Omitted because --limit ${limit} was reached`);
      continue;
    }

    const caption = extractCaptionText(msg.text);
    const meta = parseMetadata(caption, classified.fileName || fileCheck.relativePath, messageId);
    const durationSeconds = Math.floor(nonNegativeNumber(msg.duration_seconds));
    const needsDurationReview = durationSeconds === 0;
    const sizeMiB = Number((fileCheck.sizeBytes / (1024 * 1024)).toFixed(2));
    const overBotApiLimit = sizeMiB > BOT_API_UPLOAD_MIB;
    const overStandardTelegramLimit = sizeMiB > TELEGRAM_STANDARD_UPLOAD_MIB;

    if (needsDurationReview) durationReviewCount += 1;
    if (classified.isTransportStream) transportStreamCount += 1;
    if (overBotApiLimit) overBotApi50MiBCount += 1;
    if (overStandardTelegramLimit) overStandard2GiBCount += 1;

    eligible.push({
      messageId,
      date: sanitizeLine(typeof msg.date === 'string' ? msg.date : '', 40),
      relativePath: fileCheck.relativePath,
      fileName: classified.fileName || path.posix.basename(fileCheck.relativePath),
      sizeBytes: fileCheck.sizeBytes,
      sizeMiB,
      durationSeconds,
      width: positiveInt(msg.width),
      height: positiveInt(msg.height),
      mime: classified.mime,
      isDocument: classified.isDocument,
      isTransportStream: classified.isTransportStream,
      forwarded: Boolean(msg.forwarded_from),
      title: meta.title,
      course: meta.course,
      subject: meta.subject,
      topic: meta.topic,
      suggestedCaption: buildSuggestedCaption(meta, caption),
      flags: {
        needsDurationReview,
        overBotApi50MiB: overBotApiLimit,
        overStandardTelegram2GiB: overStandardTelegramLimit,
      },
    });
  }

  // Group eligible files into batches <= batchSize (aligned with pp3.ts BATCH_CAP = 40)
  const batches = [];
  for (let i = 0; i < eligible.length; i += batchSize) {
    const slice = eligible.slice(i, i + batchSize);
    batches.push({
      batchNumber: batches.length + 1,
      itemCount: slice.length,
      totalSizeMiB: Number(slice.reduce((acc, item) => acc + item.sizeMiB, 0).toFixed(2)),
      messageIdRange: `${slice[0].messageId}..${slice[slice.length - 1].messageId}`,
      files: slice.map((item) => item.relativePath),
    });
  }

  const limitations = [
    'Archive JSON metadata alone is NOT enough for Rojgar Bull playback/ingestion: Telegram Desktop result.json does not contain Bot API file_id/file_unique_id, and bots cannot read old channel history automatically.',
    'This helper is strictly dry-run and offline: it never uploads, forwards, or publishes anything automatically. Every approved video sent to the owner-only Main Bot DM arrives in STAGED state first.',
  ];

  if (metadataOnlyVideoCount > 0) {
    limitations.push(
      `${metadataOnlyVideoCount} video message(s) in result.json were exported WITHOUT local video files ("File not included" / "exceeds maximum size"). Either Forward those messages directly from your owned channel to the Main Bot DM in Telegram, OR re-export in Telegram Desktop with "Video files" enabled and a higher size limit.`
    );
  }
  if (overBotApi50MiBCount > 0) {
    limitations.push(
      `${overBotApi50MiBCount} eligible file(s) are > 50 MiB: manual upload/forward in Telegram Desktop DM works (up to 2 GB standard / 4 GB Premium), whereas automated Bot API file uploads cap at 50 MB.`
    );
  }
  if (overStandard2GiBCount > 0) {
    limitations.push(
      `${overStandard2GiBCount} eligible file(s) exceed 2000 MiB (standard Telegram Desktop upload cap; requires Telegram Premium 4 GB limit or splitting/re-encoding before DM upload).`
    );
  }
  if (durationReviewCount > 0) {
    limitations.push(
      `${durationReviewCount} eligible file(s) have 0/missing duration in export metadata (common for video documents); backend will flag them for review—not automatically proof of corruption.`
    );
  }
  if (transportStreamCount > 0) {
    limitations.push(
      `${transportStreamCount} eligible file(s) are MPEG-TS (.ts/.m2ts); backend remuxes MPEG-TS for browser playback.`
    );
  }

  const handoffSteps = [
    '1. Review the eligible list above and verify only owned, permissioned videos are selected.',
    '2. Fastest path (zero re-upload): Open your owned channel in Telegram, select approved videos (up to 40 per batch), and Forward them directly to your owner-only Main Bot private DM.',
    '3. Local archive upload path: If forwarding is not used, drag-and-drop the approved local files from each batch above into your owner-only Main Bot private DM (paste the suggestedCaption if you want Course/Subject/Topic/Title auto-parsed).',
    '4. Every video received in the owner-only Main Bot DM enters the "Owner imports" (owner_import) STAGED batch — it is NOT live on the website yet.',
    '5. Main Bot sends you the staged batch summary with Preview / Publish / Discard buttons (also visible in Admin Panel -> Reader Bots & Staging). Click Publish ONLY after reviewing the staged list.',
  ];

  return {
    mode: 'dry-run',
    schemaVersion: 1,
    channel: {
      name: chat.chatName,
      type: chat.chatType,
      id: chat.chatId,
    },
    summary: {
      totalMessagesScanned: chat.messages.length,
      eligibleCount: eligible.length,
      skippedCount: skipped.length,
      metadataOnlyVideoCount,
      batchSize,
      suggestedBatchCount: batches.length,
      totalEligibleSizeMiB: Number(eligible.reduce((acc, i) => acc + i.sizeMiB, 0).toFixed(2)),
      durationReviewCount,
      transportStreamCount,
      overBotApi50MiBCount,
      overStandard2GiBCount,
      truncatedByLimit,
      skipCounts,
    },
    limitations,
    handoffSteps,
    batches,
    eligible,
    skipped,
  };
}

export function formatHumanReport(plan) {
  const s = plan.summary;
  const lines = [];
  lines.push('=== Rojgar Bull — Owned-Channel Archive Dry-Run Plan ===');
  lines.push(`Mode: ${plan.mode.toUpperCase()} (offline, read-only, zero network/publish actions)`);
  lines.push(`Channel: ${plan.channel.name} (type: ${plan.channel.type}${plan.channel.id ? `, id: ${plan.channel.id}` : ''})`);
  lines.push(
    `Scanned: ${s.totalMessagesScanned} messages | Eligible videos: ${s.eligibleCount} (${s.totalEligibleSizeMiB} MiB) | Skipped: ${s.skippedCount}`
  );
  lines.push(`Suggested DM batches (max ${s.batchSize}/batch): ${s.suggestedBatchCount}`);
  lines.push('');

  lines.push('--- Important Limitations ---');
  for (const note of plan.limitations) {
    lines.push(`! ${note}`);
  }
  lines.push('');

  lines.push('--- Eligible Files ---');
  if (plan.eligible.length === 0) {
    lines.push('(No eligible local video files found in this export.)');
  } else {
    for (const item of plan.eligible) {
      const tags = [];
      if (item.isDocument) tags.push('doc');
      if (item.isTransportStream) tags.push('mpeg-ts');
      if (item.forwarded) tags.push('forwarded');
      if (item.flags.needsDurationReview) tags.push('review-duration');
      if (item.flags.overBotApi50MiB) tags.push('>50MiB-manual-DM');
      if (item.flags.overStandardTelegram2GiB) tags.push('>2GiB-check-limit');
      const metaTag = [item.course, item.subject, item.topic].filter(Boolean).join(' / ');
      lines.push(
        `  #${item.messageId} | ${item.relativePath} | ${item.sizeMiB} MiB | ${item.durationSeconds}s | "${item.title}"` +
          (metaTag ? ` [${metaTag}]` : '') +
          (tags.length ? ` (${tags.join(', ')})` : '')
      );
    }
  }
  lines.push('');

  lines.push('--- Skipped Breakdown ---');
  const skipEntries = Object.entries(s.skipCounts).sort((a, b) => b[1] - a[1]);
  if (skipEntries.length === 0) {
    lines.push('(None skipped)');
  } else {
    for (const [reason, count] of skipEntries) {
      lines.push(`  - ${reason}: ${count}`);
    }
  }
  lines.push('');

  lines.push('--- Next Steps: Owner-Only Main Bot DM Handoff (Staged First) ---');
  for (const step of plan.handoffSteps) {
    lines.push(`  ${step}`);
  }

  return lines.join('\n');
}

function parseCliArgs(argv) {
  const opts = {
    exportDir: '',
    json: false,
    out: '',
    chatId: '',
    batchSize: MAX_BATCH_SIZE,
    limit: 0,
    help: false,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') {
      opts.help = true;
    } else if (arg === '--json') {
      opts.json = true;
    } else if (arg === '--out') {
      opts.out = argv[++i] || '';
    } else if (arg === '--chat-id') {
      opts.chatId = argv[++i] || '';
    } else if (arg === '--batch-size') {
      opts.batchSize = Number(argv[++i]);
    } else if (arg === '--limit') {
      opts.limit = Number(argv[++i]);
    } else if (arg.startsWith('-')) {
      throw new Error(`Unknown flag: ${arg}`);
    } else if (!opts.exportDir) {
      opts.exportDir = arg;
    } else {
      throw new Error(`Unexpected extra argument: ${arg}`);
    }
  }
  return opts;
}

function usageText() {
  return [
    'Usage: node archive-plan.mjs <export-dir> [options]',
    '',
    'Offline dry-run planner for Telegram Desktop official JSON channel exports.',
    'Never contacts Telegram, reads credentials, reads file bytes, or publishes.',
    '',
    'Options:',
    '  --json              Output structured JSON dry-run plan to stdout',
    '  --out <path>        Write JSON dry-run plan to a file OUTSIDE <export-dir>',
    '  --chat-id <id>      Select one owned channel id if result.json is a multi-chat export',
    '  --batch-size <1-40> Group eligible files into batches (default: 40, matches backend cap)',
    '  --limit <n>         Cap number of eligible items included in the plan',
    '  -h, --help          Show this help message',
  ].join('\n');
}

export function runCli(argv = process.argv.slice(2)) {
  const opts = parseCliArgs(argv);
  if (opts.help || !opts.exportDir) {
    console.log(usageText());
    return opts.help ? 0 : 2;
  }

  const plan = planTelegramExport(opts.exportDir, {
    chatId: opts.chatId,
    batchSize: opts.batchSize,
    limit: opts.limit,
  });

  if (opts.out) {
    const realExportRoot = fs.realpathSync(opts.exportDir);
    const outPath = path.resolve(opts.out);
    const outParent = path.dirname(outPath);
    const realOutParent = fs.realpathSync(outParent);
    const rootPrefix = realExportRoot.endsWith(path.sep) ? realExportRoot : realExportRoot + path.sep;
    if (realOutParent === realExportRoot || realOutParent.startsWith(rootPrefix)) {
      throw new Error('Refusing to write --out inside the export directory (keep export read-only)');
    }
    try {
      const existing = fs.lstatSync(outPath);
      if (existing.isSymbolicLink()) {
        throw new Error('Refusing to overwrite symlink at --out path');
      }
    } catch (err) {
      if (err && err.code !== 'ENOENT') throw err;
    }
    fs.writeFileSync(outPath, JSON.stringify(plan, null, 2) + '\n', { encoding: 'utf8', mode: 0o600 });
  }

  if (opts.json) {
    console.log(JSON.stringify(plan, null, 2));
  } else {
    console.log(formatHumanReport(plan));
  }
  return 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  try {
    process.exitCode = runCli(process.argv.slice(2));
  } catch (err) {
    console.error(`Error: ${err?.message || 'Unknown error'}`);
    process.exitCode = 1;
  }
}
