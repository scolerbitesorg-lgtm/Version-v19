/**
 * Encrypted secret store inside the app's own SQLite DB (helper bot tokens, userbot session).
 * AES-256-GCM, a fresh random nonce per value, the secret's id and kind as authenticated data (a row cannot be
 * swapped for another one). The key comes from SECRETS_KEY (or, if unset, ADMIN_SESSION_SECRET) in the server env:
 * one key set once, then no per-bot env edits. Plain values are never returned by any list/view, never logged,
 * and exist in memory only while a bot is being called. No key configured = nothing is stored (fail closed).
 * All nodes of a cluster must share the same key (the DB snapshot carries only ciphertext).
 */
import crypto from 'node:crypto';

export type SecretKind = 'bot_token' | 'userbot_session';
export function createSecrets(db: any, env: Record<string, string | undefined> = process.env, now: () => number = Date.now) {
  db.exec(`CREATE TABLE IF NOT EXISTS ss_secrets (id TEXT PRIMARY KEY, kind TEXT NOT NULL, label TEXT NOT NULL DEFAULT '', nonce BLOB NOT NULL, ct BLOB NOT NULL,
    tag BLOB NOT NULL, hint TEXT NOT NULL DEFAULT '', created_by INTEGER, created_at INTEGER NOT NULL)`);
  const material = String(env.SECRETS_KEY || env.ADMIN_SESSION_SECRET || '');
  const key = material.length >= 16 ? crypto.scryptSync(material, 'studystreamo-secrets-v1', 32) : null;
  const aad = (id: string, kind: string) => Buffer.from(`${id}|${kind}`);
  const available = () => key !== null;
  function put(kind: SecretKind, label: string, value: string, by = 0, id = 's' + crypto.randomBytes(9).toString('base64url')): string {
    if (!key) throw new Error('No encryption key on the server: set SECRETS_KEY once (any 16+ characters), then add again.');
    if (!value) throw new Error('Empty secret.');
    const nonce = crypto.randomBytes(12), c = crypto.createCipheriv('aes-256-gcm', key, nonce);
    c.setAAD(aad(id, kind));
    const ct = Buffer.concat([c.update(Buffer.from(value, 'utf8')), c.final()]);
    // hint = last 4 chars only for tokens/sessions, so the owner can tell two entries apart without seeing the secret
    db.prepare(`INSERT INTO ss_secrets(id,kind,label,nonce,ct,tag,hint,created_by,created_at) VALUES(?,?,?,?,?,?,?,?,?)
      ON CONFLICT(id) DO UPDATE SET nonce=excluded.nonce,ct=excluded.ct,tag=excluded.tag,hint=excluded.hint,label=excluded.label`)
      .run(id, kind, String(label).slice(0, 80), nonce, ct, c.getAuthTag(), '…' + value.slice(-4), by, now());
    return id;
  }
  function get(id: string): string | null {
    if (!key || !id) return null;
    const r = db.prepare('SELECT * FROM ss_secrets WHERE id=?').get(id);
    if (!r) return null;
    try {
      const d = crypto.createDecipheriv('aes-256-gcm', key, Buffer.from(r.nonce));
      d.setAAD(aad(r.id, r.kind)); d.setAuthTag(Buffer.from(r.tag));
      return Buffer.concat([d.update(Buffer.from(r.ct)), d.final()]).toString('utf8');
    } catch { return null; } // wrong key or tampered row
  }
  const remove = (id: string) => db.prepare('DELETE FROM ss_secrets WHERE id=?').run(id).changes > 0;
  const list = (kind?: SecretKind) => db.prepare(`SELECT id,kind,label,hint,created_by,created_at FROM ss_secrets ${kind ? 'WHERE kind=?' : ''} ORDER BY created_at`).all(...(kind ? [kind] : []));
  return { available, put, get, remove, list };
}
export type SecretStore = ReturnType<typeof createSecrets>;
