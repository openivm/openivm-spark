import type { Readable } from 'node:stream';

export const rotationBudgetMs = 30 * 60 * 1000;
export const credentialMarginMs = 5 * 60 * 1000;
const audiences = new Set([
  'https://management.azure.com',
  'https://management.azure.com/',
  'https://management.core.windows.net',
  'https://management.core.windows.net/',
]);
export interface ArmCredential {
  token: string;
  expiresAt: number;
}
export function requireRotationLifetime(credential: ArmCredential, now = Date.now()): void {
  if (credential.expiresAt - now < rotationBudgetMs + credentialMarginMs) {
    throw new Error(
      'ARM credential must cover the 30-minute rotation plus 5-minute recovery margin',
    );
  }
}
export function parseArmToken(raw: string, now = Date.now()): ArmCredential {
  try {
    const token = raw.trim();
    if (token.length > 16_384 || !/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(token)) {
      throw new Error();
    }
    const pieces = token.split('.');
    const header = JSON.parse(Buffer.from(pieces[0]!, 'base64url').toString()) as { alg: string };
    const claims = JSON.parse(Buffer.from(pieces[1]!, 'base64url').toString()) as {
      aud: string;
      exp: number;
      nbf: number;
      iss: string;
      tid: string;
    };
    if (
      header.alg !== 'RS256' ||
      !audiences.has(claims.aud) ||
      !Number.isSafeInteger(claims.exp) ||
      !Number.isSafeInteger(claims.nbf) ||
      claims.nbf * 1000 > now ||
      !/^[0-9a-f-]{36}$/i.test(claims.tid) ||
      ![
        `https://sts.windows.net/${claims.tid}/`,
        `https://login.microsoftonline.com/${claims.tid}/v2.0`,
      ].includes(claims.iss)
    )
      throw new Error();
    const credential = { token, expiresAt: claims.exp * 1000 };
    requireRotationLifetime(credential, now);
    return credential;
  } catch {
    throw new Error(
      'Invalid or insufficient-lifetime AzureCloud ARM stdin credential (content suppressed)',
    );
  }
}
export async function readArmToken(input: Readable = process.stdin): Promise<ArmCredential> {
  const chunks: Buffer[] = [];
  let size = 0;
  try {
    for await (const chunk of input) {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk));
      size += bytes.length;
      if (size > 16_384) throw new Error();
      chunks.push(bytes);
    }
    return parseArmToken(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new Error('ARM stdin credential rejected (content suppressed)');
  }
}
