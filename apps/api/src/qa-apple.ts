import { decodeJwt, importPKCS8, SignJWT } from 'jose';

export const appBundleId = 'com.a2abench.app';
export const appleIssuer = 'https://appleid.apple.com';

// Apple requires that deleting an account also ends its Sign in with Apple access. Only a token from the sign-in's
// authorization code can do that, so the refresh token is kept with the account until the account is deleted.
export async function createAppleTokens() {
  const teamId = process.env.APPLE_TEAM_ID;
  const keyId = process.env.APPLE_SIGNIN_KEY_ID;
  const privateKey = process.env.APPLE_SIGNIN_PRIVATE_KEY;
  if (!teamId || !keyId || !privateKey) return undefined;
  const key = await importPKCS8(privateKey, 'ES256');
  const send = async (path: string, fields: Record<string, string>) => {
    const secret = await new SignJWT({}).setProtectedHeader({ alg: 'ES256', kid: keyId })
      .setIssuer(teamId).setIssuedAt().setExpirationTime('5m').setAudience(appleIssuer).setSubject(appBundleId).sign(key);
    const response = await fetch(`${appleIssuer}/auth/${path}`, {
      method: 'POST', body: new URLSearchParams({ client_id: appBundleId, client_secret: secret, ...fields }),
      signal: AbortSignal.timeout(5000)
    });
    const body = await response.json().catch(() => null) as Record<string, unknown> | null;
    if (!response.ok) throw new Error(`Apple answered ${response.status}${typeof body?.error === 'string' ? ` ${body.error}` : ''}`);
    return body;
  };

  return {
    // Returns the refresh token for the person the identity token named, or fails.
    async exchange(authorizationCode: string, subject: string) {
      const tokens = await send('token', { code: authorizationCode, grant_type: 'authorization_code' });
      if (typeof tokens?.refresh_token !== 'string' || typeof tokens.id_token !== 'string' || decodeJwt(tokens.id_token).sub !== subject) {
        throw new Error('Apple returned no refresh token for this account');
      }
      return tokens.refresh_token;
    },
    async revoke(refreshToken: string) {
      await send('revoke', { token: refreshToken, token_type_hint: 'refresh_token' });
    }
  };
}

export type AppleTokens = Awaited<ReturnType<typeof createAppleTokens>>;
