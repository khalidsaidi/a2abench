import { createHash, randomBytes } from 'node:crypto';
import { getAuth } from 'firebase-admin/auth';
import { jwtVerify, SignJWT, type JWTPayload } from 'jose';
import * as oidc from 'openid-client';
import type { QaAccounts } from './qa-accounts.js';
import { QaError } from './qa.js';

export const writeScope = 'a2abench:write';
const randomToken = () => randomBytes(32).toString('base64url');
const draftId = /^[a-f0-9]{32}$/;
const escape = (value: string) => value.replace(/[&<>"']/g, symbol =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[symbol] ?? symbol);

// The iOS app shell adds this token to its User-Agent. Google sign-in cannot complete in its web view.
export const isAppShell = (userAgent: string | undefined) => /\bAppShell\b/.test(userAgent ?? '');

export function renderSignIn(path: string, challenge: string, message?: string, pageScript = '', appShell = false) {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sign in to A2ABench</title>${pageScript}</head><body><main><h1>Sign in to A2ABench</h1>
${appShell ? '<p>New accounts are created on the A2ABench website. Open a2abench.xyz in a browser to create one.</p>'
    : `<p><a href="${escape(path + (path.includes('?') ? '&' : '?') + 'method=google')}">Continue with Google</a></p>`}
<h2>Use an invited account</h2>
${message ? `<p role="alert">${escape(message)}</p>` : ''}
<form method="post" action="${escape(path)}">
<input type="hidden" name="challenge" value="${escape(challenge)}">
<input type="hidden" name="decision" value="sign-in">
<p><label>Email <input type="email" name="email" autocomplete="username" maxlength="254" required></label></p>
<p><label>Password <input type="password" name="password" autocomplete="current-password" maxlength="128" required></label></p>
<button type="submit">Sign in</button></form></main></body></html>`;
}

export function createInvitedSignIn(apiKey: string | undefined) {
  if (!apiKey) return undefined;
  const endpoint = new URL('https://identitytoolkit.googleapis.com/v1/accounts:signInWithPassword');
  endpoint.searchParams.set('key', apiKey);
  return async (form: URLSearchParams) => {
    const email = form.get('email')?.trim();
    const password = form.get('password');
    if (!email || email.length > 254 || !password || password.length > 128) return null;
    const response = await fetch(endpoint, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email, password, returnSecureToken: true }),
      signal: AbortSignal.timeout(5000)
    });
    if (response.status === 429) throw new QaError(429, 'Too many sign-in attempts. Try again later.');
    if (!response.ok) {
      if (response.status === 400) return null;
      throw new QaError(503, 'Sign-in is temporarily unavailable.');
    }
    const { idToken } = await response.json() as { idToken?: unknown };
    if (typeof idToken !== 'string') return null;
    const claims = await getAuth().verifyIdToken(idToken);
    if (claims.firebase.sign_in_provider !== 'password') return null;
    return {
      ownerId: createHash('sha256').update(`${claims.iss}\0${claims.sub}`).digest('hex'),
      firebaseUid: claims.uid,
      ...(claims.email_verified && claims.email ? { email: claims.email } : {})
    };
  };
}

export type InvitedSignIn = ReturnType<typeof createInvitedSignIn>;

export function setting(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required when QA_REQUIRE_APPROVAL is enabled.`);
  return value;
}

function readCookie(header: string | undefined, name: string) {
  return header?.split(';').map(part => part.trim()).find(part => part.startsWith(`${name}=`))?.slice(name.length + 1);
}

function signedCookies(baseUrl: string, name: string) {
  const secret = Buffer.from(setting('QA_SESSION_SECRET'), 'base64url');
  if (secret.length < 32) throw new Error('QA_SESSION_SECRET must decode to at least 32 random bytes.');
  const secure = new URL(baseUrl).protocol === 'https:';
  if (!secure && !['127.0.0.1', 'localhost'].includes(new URL(baseUrl).hostname)) {
    throw new Error('Public approval must use HTTPS.');
  }
  const cookie = (value: string, maxAge: number) =>
    `${name}=${value}; Max-Age=${maxAge}; Path=/; HttpOnly; SameSite=Lax${secure ? '; Secure' : ''}`;
  const issue = (purpose: string, claims: JWTPayload, seconds: number) => new SignJWT(claims)
    .setProtectedHeader({ alg: 'HS256' }).setIssuer(baseUrl).setAudience(purpose)
    .setIssuedAt().setExpirationTime(`${seconds}s`).sign(secret);
  const verify = async (header: string | undefined, purpose: string) => {
    const value = readCookie(header, name);
    if (!value) return null;
    try {
      return (await jwtVerify(value, secret, {
        issuer: baseUrl, audience: purpose, algorithms: ['HS256'], requiredClaims: ['exp']
      })).payload;
    } catch { return null; }
  };
  return { cookie, issue, verify };
}

export async function createSignIn() {
  const url = new URL(process.env.QA_OAUTH_ISSUER || 'https://accounts.google.com');
  const configuration = await oidc.discovery(url, setting('QA_OIDC_CLIENT_ID'), setting('QA_OIDC_CLIENT_SECRET'));
  oidc.enableNonRepudiationChecks(configuration);
  return (origin: string, callbackPath: string, cookieName: string, redirectUri = `${origin}${callbackPath}`) => {
    const { cookie, issue, verify } = signedCookies(origin, cookieName);
    const purpose = `qa-login:${callbackPath}`;
    return {
      async begin(key: string) {
        const state = oidc.randomState();
        const nonce = oidc.randomNonce();
        const verifier = oidc.randomPKCECodeVerifier();
        const url = oidc.buildAuthorizationUrl(configuration, {
          redirect_uri: redirectUri, scope: 'openid email', state, nonce,
          code_challenge: await oidc.calculatePKCECodeChallenge(verifier), code_challenge_method: 'S256'
        });
        return { url: url.href, cookie: cookie(await issue(purpose, { state, nonce, verifier, key }, 600), 600) };
      },
      async finish(header: string | undefined, search: string) {
        const login = await verify(header, purpose);
        if (!login || typeof login.state !== 'string' || typeof login.nonce !== 'string' ||
            typeof login.verifier !== 'string' || typeof login.key !== 'string') {
          throw new QaError(400, 'Sign-in expired. Open the original link again.');
        }
        const callback = new URL(redirectUri);
        callback.search = search;
        let claims: oidc.IDToken | undefined;
        try {
          const tokens = await oidc.authorizationCodeGrant(configuration, callback, {
            pkceCodeVerifier: login.verifier, expectedState: login.state, expectedNonce: login.nonce, idTokenExpected: true
          });
          claims = tokens.claims();
        } catch {
          throw new QaError(400, 'Sign-in did not complete. Open the original link to try again.');
        }
        if (!claims?.sub) throw new QaError(400, 'Sign-in did not identify an account.');
        const ownerId = createHash('sha256').update(`${configuration.serverMetadata().issuer}\0${claims.sub}`).digest('hex');
        const email = claims.email_verified === true && typeof claims.email === 'string' ? claims.email : undefined;
        return { key: login.key, ownerId, ...(email ? { email } : {}) };
      },
      clearCookie: () => cookie('', 0)
    };
  };
}

export type SignIn = Awaited<ReturnType<typeof createSignIn>>;

export function createQaIdentity(baseUrl: string, signIn: SignIn, accounts: QaAccounts, writerTokens: {
  issuer: string;
  verify(token: string): Promise<{ ownerId: string; scope: string } | null>;
}) {
  const callbackPath = '/v1/publish/callback';
  const resourceMetadataPath = '/.well-known/oauth-protected-resource/mcp';
  const resource = `${baseUrl}/mcp`;
  const { cookie, issue, verify } = signedCookies(baseUrl, '__session');
  const browser = signIn(baseUrl, callbackPath, '__session');
  const siteSignIn = 'site-drafts';
  const loginKey = (id?: string, next?: string | null) => {
    if (id === undefined) return next && /^(?:\/(?:settings|delete-account)|\/q\/[a-f0-9]{32})$/.test(next) ? next : siteSignIn;
    if (!draftId.test(id)) throw new QaError(404, 'Draft not found.');
    return id;
  };
  const reviewCookie = async (login: Parameters<typeof accounts.signIn>[0]) =>
    cookie(await issue('qa-review', { sub: login.ownerId, sessionKey: await accounts.signIn(login), csrf: randomToken() }, 8 * 60 * 60), 8 * 60 * 60);

  return {
    callbackPath,
    resourceMetadataPath,
    writeScope,
    resourceMetadata: { resource, authorization_servers: [writerTokens.issuer], scopes_supported: [writeScope], bearer_methods_supported: ['header'] },
    challenge: (insufficient = false) =>
      `Bearer resource_metadata="${baseUrl}${resourceMetadataPath}", scope="${writeScope}", ${insufficient
        ? 'error="insufficient_scope", error_description="Allow posting access to create drafts."'
        : 'error="invalid_token", error_description="Sign in to create drafts."'}`,
    async requireWriter(authorization?: string) {
      const match = /^Bearer (\S+)$/i.exec(authorization ?? '');
      if (!match) throw new QaError(401, 'Sign in to prepare a post.');
      const token = await writerTokens.verify(match[1]);
      if (!token || !await accounts.writerExists(token.ownerId)) throw new QaError(401, 'Sign in again to prepare a post.');
      if (!token.scope.split(/\s+/).includes(writeScope)) {
        throw new QaError(403, 'Allow posting access to prepare a draft.');
      }
      return token.ownerId;
    },
    async beginLogin(id?: string, next?: string | null) {
      return browser.begin(loginKey(id, next));
    },
    async beginInvitedLogin(id?: string, next?: string | null) {
      const key = loginKey(id, next);
      const challenge = randomToken();
      return { challenge, cookie: cookie(await issue('qa-invited-login', { id: key, challenge }, 600), 600) };
    },
    async checkInvitedLogin(header: string | undefined, id: string | undefined, challenge: string | null, next?: string | null) {
      const claims = await verify(header, 'qa-invited-login');
      if (!claims || !challenge || loginKey(id, next) !== claims.id || challenge !== claims.challenge) {
        throw new QaError(403, 'Sign-in expired. Open the original sign-in or draft link again.');
      }
      return challenge;
    },
    reviewCookie,
    clearSession: () => cookie('', 0),
    postSignIn: (next?: string | null) => {
      const key = loginKey(undefined, next);
      return key === siteSignIn ? '/connector#webmcp' : key;
    },
    async finishLogin(header: string | undefined, search: string) {
      const { key, ...login } = await browser.finish(header, search);
      const destination = draftId.test(key) ? `/v1/publish/${key}` : loginKey(undefined, key);
      return { destination: destination === siteSignIn ? '/connector#webmcp' : destination, cookie: await reviewCookie(login) };
    },
    async session(header: string | undefined) {
      const claims = await verify(header, 'qa-review');
      if (typeof claims?.sub !== 'string' || typeof claims.csrf !== 'string' || typeof claims.sessionKey !== 'string' ||
          await accounts.sessionKey(claims.sub) !== claims.sessionKey) return null;
      return { ownerId: claims.sub, csrf: claims.csrf, sessionKey: claims.sessionKey };
    }
  };
}

export type QaIdentity = ReturnType<typeof createQaIdentity>;
