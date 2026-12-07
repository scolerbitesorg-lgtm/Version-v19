import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import {
  planTelegramExport,
  formatHumanReport,
  resolveContainedFile,
  extractCaptionText,
} from '../archive-plan.mjs';

const SCRIPT_PATH = path.resolve(import.meta.dirname, '../archive-plan.mjs');

function makeTempDir(prefix = 'rb-archive-test-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function writeFile(filePath, content) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, content);
}

test('dry-run classifies eligible videos, metadata, transport streams, skipped reasons, and batches', () => {
  const root = makeTempDir();
  try {
    const payloadMarker = 'SECRET_VIDEO_BYTES_MUST_NEVER_BE_LOGGED_998877';
    writeFile(path.join(root, 'video_files', 'lec01.mp4'), payloadMarker);
    writeFile(path.join(root, 'files', 'live_clip.ts'), 'TS_DATA_BYTES');
    writeFile(path.join(root, 'files', 'Physics_Ch2_Optics.mkv'), 'MKV_DATA_BYTES');
    writeFile(path.join(root, 'video_files', 'empty.mp4'), '');
    writeFile(path.join(root, 'files', 'notes.pdf'), 'PDF_BYTES');
    fs.mkdirSync(path.join(root, 'video_files', 'fake_dir.mp4'), { recursive: true });

    const exportJson = {
      name: 'Rojgar Bull SSC Batch',
      type: 'private_channel',
      id: 199887766,
      messages: [
        // 1. Service message -> skipped
        { id: 1, type: 'service', action: 'create_channel' },
        // 2. Standard video with structured caption
        {
          id: 10,
          type: 'message',
          date: '2026-10-01T10:00:00',
          media_type: 'video_file',
          file: 'video_files/lec01.mp4',
          mime_type: 'video/mp4',
          duration_seconds: 1845,
          width: 1280,
          height: 720,
          text: 'Course: SSC GD 2026\nSubject: Maths\nTopic: Ratio\nTitle: Lecture 01 Intro',
        },
        // 3. MPEG-TS sent as document with array text entities & missing duration
        {
          id: 11,
          type: 'message',
          date: '2026-10-02T10:00:00',
          file: 'files/live_clip.ts',
          file_name: 'live_clip.ts',
          mime_type: 'application/mp2t',
          forwarded_from: 'Rojgar Bull Studio',
          text: ['#2\n', { type: 'bold', text: 'History Class 02' }],
        },
        // 4. Captionless MKV document -> fallback title from filename
        {
          id: 12,
          type: 'message',
          date: '2026-10-03T10:00:00',
          file: 'files/Physics_Ch2_Optics.mkv',
          mime_type: 'video/x-matroska',
          duration_seconds: 600,
          text: '',
        },
        // 5. Excluded animation (GIF)
        {
          id: 13,
          type: 'message',
          media_type: 'animation',
          file: 'video_files/lec01.mp4',
          mime_type: 'video/mp4',
        },
        // 6. Excluded video_message (round video note)
        {
          id: 14,
          type: 'message',
          media_type: 'video_message',
          file: 'video_files/lec01.mp4',
          mime_type: 'video/mp4',
        },
        // 7. Non-video document (PDF)
        {
          id: 15,
          type: 'message',
          file: 'files/notes.pdf',
          mime_type: 'application/pdf',
        },
        // 8. Metadata-only placeholder (File not included)
        {
          id: 16,
          type: 'message',
          media_type: 'video_file',
          file: '(File not included. Change data exporting settings to download.)',
          mime_type: 'video/mp4',
          duration_seconds: 900,
          text: 'Old class not downloaded',
        },
        // 9. Metadata-only placeholder (exceeds maximum size)
        {
          id: 17,
          type: 'message',
          media_type: 'video_file',
          file: '(File exceeds maximum size. Change data exporting settings to download.)',
          mime_type: 'video/mp4',
        },
        // 10. Missing file on disk
        {
          id: 18,
          type: 'message',
          media_type: 'video_file',
          file: 'video_files/missing.mp4',
          mime_type: 'video/mp4',
        },
        // 11. Empty 0-byte file
        {
          id: 19,
          type: 'message',
          media_type: 'video_file',
          file: 'video_files/empty.mp4',
          mime_type: 'video/mp4',
        },
        // 12. Directory pretending to be .mp4
        {
          id: 20,
          type: 'message',
          media_type: 'video_file',
          file: 'video_files/fake_dir.mp4',
          mime_type: 'video/mp4',
        },
        // 13. Duplicate message ID
        {
          id: 10,
          type: 'message',
          media_type: 'video_file',
          file: 'video_files/lec01.mp4',
          mime_type: 'video/mp4',
        },
        // 14. Duplicate file path on new message ID
        {
          id: 21,
          type: 'message',
          media_type: 'video_file',
          file: 'video_files/lec01.mp4',
          mime_type: 'video/mp4',
        },
        // 15. Protected content message
        {
          id: 22,
          type: 'message',
          media_type: 'video_file',
          has_protected_content: true,
          file: 'video_files/lec01.mp4',
          mime_type: 'video/mp4',
        },
      ],
    };
    writeFile(path.join(root, 'result.json'), JSON.stringify(exportJson));

    const plan = planTelegramExport(root, { batchSize: 2 });

    assert.equal(plan.mode, 'dry-run');
    assert.equal(plan.channel.name, 'Rojgar Bull SSC Batch');
    assert.equal(plan.summary.totalMessagesScanned, 15);
    assert.equal(plan.summary.eligibleCount, 3);
    assert.equal(plan.summary.skippedCount, 12);
    assert.equal(plan.summary.metadataOnlyVideoCount, 2);
    assert.equal(plan.summary.durationReviewCount, 1);
    assert.equal(plan.summary.transportStreamCount, 1);
    assert.equal(plan.summary.suggestedBatchCount, 2); // 3 items with batchSize=2 -> [2, 1]

    // Verify eligible item parsing
    const [e1, e2, e3] = plan.eligible;
    assert.equal(e1.messageId, 10);
    assert.equal(e1.course, 'SSC GD 2026');
    assert.equal(e1.subject, 'Maths');
    assert.equal(e1.topic, 'Ratio');
    assert.equal(e1.title, 'Lecture 01 Intro');
    assert.equal(e1.isDocument, false);
    assert.equal(e1.flags.needsDurationReview, false);
    assert.match(e1.suggestedCaption, /Course: SSC GD 2026/);

    assert.equal(e2.messageId, 11);
    assert.equal(e2.title, 'History Class 02');
    assert.equal(e2.isDocument, true);
    assert.equal(e2.isTransportStream, true);
    assert.equal(e2.mime, 'video/mp2t');
    assert.equal(e2.forwarded, true);
    assert.equal(e2.flags.needsDurationReview, true);

    assert.equal(e3.messageId, 12);
    assert.equal(e3.title, 'Physics Ch2 Optics');
    assert.equal(e3.isDocument, true);

    // Verify skip reason counts
    assert.equal(plan.summary.skipCounts.service_or_non_message, 1);
    assert.equal(plan.summary.skipCounts.excluded_media_type, 2);
    assert.equal(plan.summary.skipCounts.not_video_media, 1);
    assert.equal(plan.summary.skipCounts.export_file_not_included, 2);
    assert.equal(plan.summary.skipCounts.file_missing_on_disk, 1);
    assert.equal(plan.summary.skipCounts.empty_file, 1);
    assert.equal(plan.summary.skipCounts.not_regular_file, 1);
    assert.equal(plan.summary.skipCounts.duplicate_message_id, 1);
    assert.equal(plan.summary.skipCounts.duplicate_file_path, 1);
    assert.equal(plan.summary.skipCounts.protected_or_restricted, 1);

    // Verify explicit metadata-only limitation notice
    assert.ok(
      plan.limitations.some((l) => l.includes('Archive JSON metadata alone is NOT enough')),
      'Must warn that archive JSON metadata alone is insufficient'
    );
    assert.ok(
      plan.limitations.some((l) => l.includes('2 video message(s)') && l.includes('WITHOUT local video files')),
      'Must report exact count of metadata-only videos'
    );

    // Verify file payload bytes are NEVER read or logged
    const humanText = formatHumanReport(plan);
    const serializedJson = JSON.stringify(plan);
    assert.equal(humanText.includes(payloadMarker), false);
    assert.equal(serializedJson.includes(payloadMarker), false);
    assert.match(humanText, /STAGED/i);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('blocks path traversal, absolute paths, null bytes, backslashes, and symlink escapes', () => {
  const outer = makeTempDir('rb-outer-');
  const exportRoot = path.join(outer, 'export');
  fs.mkdirSync(path.join(exportRoot, 'video_files'), { recursive: true });

  try {
    const outsideSecret = path.join(outer, 'secret.mp4');
    writeFile(outsideSecret, 'OUTSIDE_SECRET_PAYLOAD_DO_NOT_TOUCH');
    writeFile(path.join(exportRoot, 'video_files', 'safe.mp4'), 'SAFE_VIDEO');

    // Symlink inside exportRoot pointing outside exportRoot
    fs.symlinkSync(outsideSecret, path.join(exportRoot, 'video_files', 'escape_link.mp4'));
    // Broken symlink inside exportRoot
    fs.symlinkSync(path.join(exportRoot, 'video_files', 'nope.mp4'), path.join(exportRoot, 'video_files', 'broken_link.mp4'));

    const exportJson = {
      name: 'Traversal Test',
      type: 'private_channel',
      id: 42,
      messages: [
        { id: 1, type: 'message', media_type: 'video_file', file: '../secret.mp4', mime_type: 'video/mp4' },
        { id: 2, type: 'message', media_type: 'video_file', file: 'video_files/../../secret.mp4', mime_type: 'video/mp4' },
        { id: 3, type: 'message', media_type: 'video_file', file: outsideSecret, mime_type: 'video/mp4' },
        { id: 4, type: 'message', media_type: 'video_file', file: 'video_files\\..\\secret.mp4', mime_type: 'video/mp4' },
        { id: 5, type: 'message', media_type: 'video_file', file: 'video_files/safe.mp4\0.jpg', mime_type: 'video/mp4' },
        { id: 6, type: 'message', media_type: 'video_file', file: 'video_files/escape_link.mp4', mime_type: 'video/mp4' },
        { id: 7, type: 'message', media_type: 'video_file', file: 'video_files/broken_link.mp4', mime_type: 'video/mp4' },
        { id: 8, type: 'message', media_type: 'video_file', file: 'video_files/safe.mp4', mime_type: 'video/mp4', duration_seconds: 12 },
      ],
    };
    writeFile(path.join(exportRoot, 'result.json'), JSON.stringify(exportJson));

    const plan = planTelegramExport(exportRoot);
    assert.equal(plan.summary.eligibleCount, 1);
    assert.equal(plan.eligible[0].messageId, 8);
    assert.equal(plan.summary.skipCounts.path_traversal_or_invalid_path, 5);
    assert.equal(plan.summary.skipCounts.symlink_escape, 2);
    assert.equal(JSON.stringify(plan).includes('OUTSIDE_SECRET_PAYLOAD'), false);

    // Direct unit check on resolveContainedFile
    const realRoot = fs.realpathSync(exportRoot);
    assert.equal(resolveContainedFile(realRoot, 'C:\\Windows\\video.mp4').reason, 'path_traversal_or_invalid_path');
    assert.equal(resolveContainedFile(realRoot, './video_files/safe.mp4').reason, 'path_traversal_or_invalid_path');
  } finally {
    fs.rmSync(outer, { recursive: true, force: true });
  }
});

test('rejects symlinked result.json pointing outside export root', () => {
  const outer = makeTempDir('rb-json-escape-');
  const exportRoot = path.join(outer, 'export');
  fs.mkdirSync(exportRoot, { recursive: true });
  try {
    const outsideJson = path.join(outer, 'outside.json');
    writeFile(outsideJson, JSON.stringify({ name: 'Outside', messages: [] }));
    fs.symlinkSync(outsideJson, path.join(exportRoot, 'result.json'));

    assert.throws(
      () => planTelegramExport(exportRoot),
      /symlink_escape/
    );
  } finally {
    fs.rmSync(outer, { recursive: true, force: true });
  }
});

test('enforces result.json size bound and multi-chat --chat-id selector', () => {
  const root = makeTempDir('rb-multi-');
  try {
    writeFile(path.join(root, 'video_files', 'c1.mp4'), 'BYTES_1');
    const multiJson = {
      chats: {
        list: [
          {
            id: 1001,
            name: 'Owned Channel A',
            type: 'private_channel',
            messages: [
              { id: 5, type: 'message', media_type: 'video_file', file: 'video_files/c1.mp4', mime_type: 'video/mp4', duration_seconds: 30 },
            ],
          },
          { id: 1002, name: 'Personal DM', type: 'personal_chat', messages: [] },
        ],
      },
    };
    writeFile(path.join(root, 'result.json'), JSON.stringify(multiJson));

    // Must refuse without --chat-id so unrelated chats are never mixed
    assert.throws(() => planTelegramExport(root), /Pass --chat-id/);

    // Succeeds when selecting owned channel id
    const plan = planTelegramExport(root, { chatId: '1001' });
    assert.equal(plan.channel.name, 'Owned Channel A');
    assert.equal(plan.summary.eligibleCount, 1);

    // Enforces maxJsonBytes bound
    assert.throws(() => planTelegramExport(root, { chatId: '1001', maxJsonBytes: 50 }), /exceeds safety bound/);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('CLI dry-run (--json, default report, --out safety) never logs env secrets', () => {
  const outer = makeTempDir('rb-cli-');
  const exportRoot = path.join(outer, 'export');
  const outFile = path.join(outer, 'plan.json');
  try {
    writeFile(path.join(exportRoot, 'video_files', 'demo.mp4'), 'DEMO_VIDEO_BYTES_XYZ');
    writeFile(
      path.join(exportRoot, 'result.json'),
      JSON.stringify({
        name: 'CLI Channel',
        type: 'private_channel',
        id: 777,
        messages: [
          { id: 1, type: 'message', media_type: 'video_file', file: 'video_files/demo.mp4', mime_type: 'video/mp4', duration_seconds: 95, text: 'Demo Lesson' },
        ],
      })
    );

    const fakeSecret = 'TEST_BOT_TOKEN_SENTINEL__NOT_A_CREDENTIAL';
    const env = { ...process.env, TELEGRAM_BOT_TOKEN: fakeSecret, ADMIN_SESSION_SECRET: 'fixture-session!' };

    const jsonOut = execFileSync(process.execPath, [SCRIPT_PATH, exportRoot, '--json', '--out', outFile], {
      encoding: 'utf8',
      env,
    });
    const parsed = JSON.parse(jsonOut);
    assert.equal(parsed.mode, 'dry-run');
    assert.equal(parsed.summary.eligibleCount, 1);
    assert.equal(jsonOut.includes(fakeSecret), false);
    assert.equal(jsonOut.includes('fixture-session!'), false);
    assert.equal(jsonOut.includes('DEMO_VIDEO_BYTES_XYZ'), false);
    assert.ok(fs.existsSync(outFile));

    const humanOut = execFileSync(process.execPath, [SCRIPT_PATH, exportRoot], { encoding: 'utf8', env });
    assert.match(humanOut, /Rojgar Bull — Owned-Channel Archive Dry-Run Plan/);
    assert.match(humanOut, /Owner-Only Main Bot DM Handoff/);
    assert.equal(humanOut.includes(fakeSecret), false);

    // Refuses to overwrite a symlink at --out
    const outSymlink = path.join(outer, 'evil-out.json');
    fs.symlinkSync(path.join(exportRoot, 'result.json'), outSymlink);
    assert.throws(() => {
      execFileSync(process.execPath, [SCRIPT_PATH, exportRoot, '--out', outSymlink], {
        encoding: 'utf8',
        stdio: 'pipe',
      });
    }, /Refusing to overwrite symlink/);

    // Refuses to write --out inside exportRoot
    assert.throws(() => {
      execFileSync(process.execPath, [SCRIPT_PATH, exportRoot, '--out', path.join(exportRoot, 'plan.json')], {
        encoding: 'utf8',
        stdio: 'pipe',
      });
    }, /Refusing to write --out inside the export directory/);
  } finally {
    fs.rmSync(outer, { recursive: true, force: true });
  }
});

test('extractCaptionText handles strings, mixed arrays, and control chars cleanly', () => {
  assert.equal(extractCaptionText('Hello\u0000World'), 'HelloWorld');
  assert.equal(
    extractCaptionText(['Course: ', { type: 'bold', text: 'UP Police' }, '\nTitle: Set 1']),
    'Course: UP Police\nTitle: Set 1'
  );
  assert.equal(extractCaptionText(null), '');
});
