import { randomBytes, scrypt as scryptCb, timingSafeEqual, type ScryptOptions } from 'node:crypto';
import type { Database } from '../config/database.js';

export const USER_ROLES = ['viewer', 'admin'] as const;
export type UserRole = (typeof USER_ROLES)[number];

const SCRYPT = { N: 16_384, r: 8, p: 1, keylen: 64, maxmem: 64 * 1024 * 1024 };

function scrypt(password: string, salt: Buffer, keylen: number, opts: ScryptOptions): Promise<Buffer> {
  return new Promise((resolve, reject) => scryptCb(password, salt, keylen, opts, (err, key) => (err ? reject(err) : resolve(key))));
}

/** "scrypt$N$r$p$<salt b64>$<hash b64>" */
export async function hashPassword(password: string): Promise<string> {
  const salt = randomBytes(16);
  const key = await scrypt(password.normalize('NFKC'), salt, SCRYPT.keylen, SCRYPT);
  return ['scrypt', SCRYPT.N, SCRYPT.r, SCRYPT.p, salt.toString('base64'), key.toString('base64')].join('$');
}

export async function verifyPassword(password: string, stored: string): Promise<boolean> {
  const parts = stored.split('$');
  if (parts.length !== 6 || parts[0] !== 'scrypt') return false;
  const [, n, r, p, saltB64, hashB64] = parts as [string, string, string, string, string, string];
  const expected = Buffer.from(hashB64, 'base64');
  const key = await scrypt(password.normalize('NFKC'), Buffer.from(saltB64, 'base64'), expected.length, {
    N: Number(n),
    r: Number(r),
    p: Number(p),
    maxmem: SCRYPT.maxmem,
  });
  return key.length === expected.length && timingSafeEqual(key, expected);
}

export class EmailTakenError extends Error {
  override name = 'EmailTakenError';
}

export interface PublicUser {
  id: string;
  email: string;
  name: string;
  role: UserRole;
}

type UserRow = { id: string; email: string; name: string; role: string };

function toPublic(u: UserRow): PublicUser {
  return { id: u.id, email: u.email, name: u.name, role: u.role === 'admin' ? 'admin' : 'viewer' };
}

export const normalizeEmail = (email: string) => email.trim().toLowerCase();

/** Dashboard accounts. Tokens are issued by the auth routes with the API's JWT signer. */
export class AuthService {
  /** Hash checked when the email is unknown, so response time does not reveal which emails exist. */
  private dummyHash: Promise<string> | null = null;

  constructor(private readonly db: Database) {}

  async register(input: { email: string; name: string; password: string; role?: UserRole }): Promise<PublicUser> {
    const email = normalizeEmail(input.email);
    if (await this.db.user.findUnique({ where: { email } })) throw new EmailTakenError('An account with this email already exists');
    try {
      const user = await this.db.user.create({
        data: { email, name: input.name.trim(), passwordHash: await hashPassword(input.password), role: input.role ?? 'viewer' },
      });
      return toPublic(user);
    } catch (err) {
      if ((err as { code?: string }).code === 'P2002') throw new EmailTakenError('An account with this email already exists');
      throw err;
    }
  }

  /** Returns the user when the credentials are valid, otherwise null. */
  async authenticate(emailInput: string, password: string): Promise<PublicUser | null> {
    const user = await this.db.user.findUnique({ where: { email: normalizeEmail(emailInput) } });
    if (!user) {
      this.dummyHash ??= hashPassword(randomBytes(16).toString('hex'));
      await verifyPassword(password, await this.dummyHash);
      return null;
    }
    if (!(await verifyPassword(password, user.passwordHash))) return null;
    await this.db.user.update({ where: { id: user.id }, data: { lastLoginAt: new Date() } });
    return toPublic(user);
  }

  async getById(id: string): Promise<PublicUser | null> {
    if (!/^[0-9a-f-]{36}$/i.test(id)) return null;
    const user = await this.db.user.findUnique({ where: { id } });
    return user ? toPublic(user) : null;
  }
}
