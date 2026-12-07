export type CourseCategory =
  | 'Full-Stack Engineering'
  | 'Data Structures & Algorithms'
  | 'Cloud & DevOps'
  | 'System Design'
  | 'AI & Machine Learning';

export type CourseLevel = 'Beginner' | 'Intermediate' | 'Advanced';

export type VideoStreamType = 'proxy_mtproto' | 'proxy_botapi' | 'demo_interactive';

export interface Course {
  id: string;
  title: string;
  slug: string;
  category: CourseCategory;
  instructorName: string;
  description: string;
  level: CourseLevel;
  totalLectures: number;
  totalHours: string;
  telegramChannelId: string;
  isPublished: boolean;
  authorId: string;
  createdAt?: unknown;
  updatedAt?: unknown;
}

export interface Subject {
  id: string;
  courseId: string;
  title: string;
  description: string;
  orderIndex: number;
  isPublished: boolean;
  authorId: string;
  createdAt?: unknown;
  updatedAt?: unknown;
}

export interface Topic {
  id: string;
  courseId: string;
  subjectId: string;
  title: string;
  orderIndex: number;
  isPublished: boolean;
  authorId: string;
  createdAt?: unknown;
  updatedAt?: unknown;
}

export interface Lecture {
  id: string;
  courseId: string;
  subjectId: string;
  topicId: string;
  title: string;
  description: string;
  duration: string;
  orderIndex: number;
  telegramMessageId: number;
  telegramFileHash: string;
  videoStreamType: VideoStreamType;
  noteTitle: string;
  noteTelegramFileHash: string;
  notePageCount: number;
  noteContentMarkdown: string;
  isPublished: boolean;
  authorId: string;
  createdAt?: unknown;
  updatedAt?: unknown;
}

export interface StudentProgress {
  id: string;
  userId: string;
  courseId: string;
  lectureId: string;
  status: 'in_progress' | 'completed';
  watchedSeconds: number;
  studentNote: string;
  createdAt?: unknown;
  updatedAt?: unknown;
}

export interface UserProfile {
  uid: string;
  displayName: string;
  email: string;
  completedLecturesCount: number;
  totalWatchSeconds: number;
  lastActiveCourseId: string;
  createdAt?: unknown;
  updatedAt?: unknown;
}

export interface SignedStreamSession {
  token: string;
  expiresAt: number;
  streamUrl: string;
  noteDownloadUrl: string;
  watermarkFingerprint: string;
  transportMode: string;
  hasRealTelegramVideo?: boolean;
}

// Validation constants synchronized verbatim with firebase-blueprint.json & firestore.rules
export const VALIDATION_RULES = {
  ID_PATTERN: /^[a-zA-Z0-9_\-]+$/,
  MAX_ID_LENGTH: 128,
  COURSE_TITLE_MAX: 120,
  COURSE_SLUG_MAX: 80,
  COURSE_DESC_MAX: 600,
  INSTRUCTOR_MAX: 80,
  CHANNEL_ID_MAX: 64,
  SUBJECT_TITLE_MAX: 120,
  SUBJECT_DESC_MAX: 400,
  TOPIC_TITLE_MAX: 120,
  LECTURE_TITLE_MAX: 160,
  LECTURE_DESC_MAX: 800,
  NOTE_MARKDOWN_MAX: 4000,
  STUDENT_NOTE_MAX: 1000,
};

export function sanitizeId(raw: string): string {
  const cleaned = raw
    .trim()
    .replace(/[^a-zA-Z0-9_\-]/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-|-$/g, '')
    .slice(0, VALIDATION_RULES.MAX_ID_LENGTH);
  return cleaned || `id_${Date.now()}`;
}

export function clampString(val: string, maxLength: number, fallback = 'Untitled'): string {
  const trimmed = val.trim();
  if (!trimmed) return fallback.slice(0, maxLength);
  return trimmed.slice(0, maxLength);
}
