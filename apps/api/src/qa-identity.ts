import { createHash, randomBytes } from 'node:crypto';
import type { FastifyBaseLogger } from 'fastify';
import { getAuth } from 'firebase-admin/auth';
import { createRemoteJWKSet, errors, jwtVerify, SignJWT, type JWTPayload } from 'jose';
import * as oidc from 'openid-client';
import type { QaAccounts } from './qa-accounts.js';
import { appBundleId, appleIssuer, type AppleTokens } from './qa-apple.js';
import type { SingleUse } from './qa-oauth-store.js';
import { signInScript } from './qa-pwa.js';
import { QaError } from './qa.js';

export const writeScope = 'a2abench:write';

/**
 * Origins the connector is served from. The first is the public site. QA_MCP_DIRECT_ORIGIN adds a host that reaches
 * this service without Firebase Hosting in between, which streams responses; a sign-in token names the address it
 * is for, so each origin is its own protected resource.
 */
export function connectorOrigins(baseUrl: string) {
  const direct = process.env.QA_MCP_DIRECT_ORIGIN?.trim();
  if (!direct) return [baseUrl];
  const url = new URL(direct);
  if (url.protocol !== 'https:' || url.pathname !== '/' || url.search || url.hash) throw new Error('QA_MCP_DIRECT_ORIGIN must be an HTTPS origin.');
  return [...new Set([baseUrl, url.origin])];
}
const randomToken = () => randomBytes(32).toString('base64url');
const draftId = /^[a-f0-9]{32}$/;
const escape = (value: string) => value.replace(/[&<>"']/g, symbol =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[symbol] ?? symbol);

// The iOS app shell adds this token to its User-Agent. Google sign-in cannot complete in its web view, so newer
// shells open it in the system sign-in sheet and show Apple's own sheet for Sign in with Apple.
export const isAppShell = (userAgent: string | undefined) => /\bAppShell\b/.test(userAgent ?? '');
const appleKeys = createRemoteJWKSet(new URL(`${appleIssuer}/auth/keys`));
const ownerIdFor = (issuer: string, subject: string) => createHash('sha256').update(`${issuer}\0${subject}`).digest('hex');
// Ties a sign-in finished in the system sheet to the sign-in page that started it, without revealing the challenge.
const appBinding = (challenge: string) => createHash('sha256').update(challenge).digest('base64url');
export const isAppBinding = (value: string | null): value is string => !!value && /^[A-Za-z0-9_-]{43}$/.test(value);

/** Look shared by the pages a person passes through to sign in, connect a client and review a post. */
export const flowStyle = `<style>:root{color-scheme:dark;--ink:#f1f8ff;--muted:#b4c7d8;--base:#0b1f33;--panel:#10283f;--line:#365268;--signal:#2ad4d1}*{box-sizing:border-box}[hidden]{display:none!important}body{margin:0;min-height:100vh;background:var(--base);color:var(--ink);font:1rem/1.55 "Trebuchet MS",system-ui,sans-serif;padding:clamp(1.5rem,8vh,5rem) 1rem}main{width:min(100%,30rem);margin:0 auto;background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:2rem}main.wide{width:min(100%,44rem)}.brand{display:flex;align-items:center;gap:.6rem;font-weight:700;font-size:1.05rem;margin:0 0 1.5rem;color:var(--ink)}.mark{border:.2rem solid var(--signal);width:1.05rem;height:.85rem}h1{font-size:1.5rem;line-height:1.25;margin:0 0 .75rem}p{margin:0 0 1rem;color:var(--muted)}p strong{color:var(--ink)}a{color:var(--signal);text-underline-offset:.2em}.btn,button{display:inline-flex;align-items:center;justify-content:center;min-height:44px;padding:.55rem 1.2rem;border-radius:8px;border:1px solid var(--line);background:transparent;color:var(--ink);font:inherit;font-weight:700;text-decoration:none;cursor:pointer}.primary{background:var(--signal);border-color:var(--signal);color:#062030}.full{width:100%}.actions{display:flex;gap:.75rem;flex-wrap:wrap;margin-top:1.5rem}.actions .primary{flex:1}details{margin-top:1.5rem;border-top:1px solid var(--line);padding-top:1rem;color:var(--muted);font-size:.9rem}summary{cursor:pointer}label{display:block;margin:.75rem 0;color:var(--muted)}input[type=email],input[type=password]{display:block;width:100%;margin-top:.25rem;min-height:44px;padding:.5rem .7rem;border-radius:8px;border:1px solid var(--line);background:var(--base);color:var(--ink);font:inherit;font-size:max(16px,1rem)}[role=alert]{color:#ffb4a8}dl{margin:1.25rem 0;border:1px solid var(--line);border-radius:10px;padding:1rem 1.1rem;background:var(--base)}dt{font-size:.8rem;text-transform:uppercase;letter-spacing:.06em;color:var(--muted)}dd{margin:0 0 1rem;white-space:pre-wrap;overflow-wrap:anywhere}dd:last-child{margin-bottom:0}:focus-visible{outline:2px solid var(--signal);outline-offset:3px}#app-sign-in button{width:100%;margin-bottom:.25rem}#apple-sign-in{background:#000;color:#fff;border:1px solid #8e8e93;font-size:19px;font-weight:500}#apple-sign-in span{font-family:-apple-system}</style>`;
export const flowBrand = '<p class="brand"><span class="mark" aria-hidden="true"></span>A2ABench</p>';

export function renderSignIn(path: string, challenge: string, message?: string, pageScript = '', appShell = false) {
  const google = escape(path + (path.includes('?') ? '&' : '?') + 'method=google');
  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sign in to A2ABench</title>
${flowStyle}
${pageScript}${appShell ? signInScript : ''}</head><body><main>${flowBrand}<h1>Sign in to A2ABench</h1>
<p>Your assistant drafts posts for this account. Nothing is published without your yes.</p>
${appShell ? `<div id="app-sign-in" data-challenge="${escape(challenge)}" data-google="${google}&amp;app=${appBinding(challenge)}">
<p><button type="button" id="apple-sign-in" hidden><span aria-hidden="true">&#xF8FF;</span> Sign in with Apple</button></p>
<p><button type="button" id="google-sign-in" hidden>Continue with Google</button></p>
<p id="website-accounts">New accounts are created on the A2ABench website. Open a2abench.xyz in a browser to create one.</p>
<p id="app-sign-in-status" role="alert"></p></div>`
    : `<p><a class="btn primary full" href="${google}">Continue with Google</a></p>`}
<details${message ? ' open' : ''}><summary>Reviewing A2ABench for a directory? Sign in with the test account you were given</summary>
${message ? `<p role="alert">${escape(message)}</p>` : ''}
<form method="post" action="${escape(path)}">
<input type="hidden" name="challenge" value="${escape(challenge)}">
<input type="hidden" name="decision" value="sign-in">
<p><label>Email <input type="email" name="email" autocomplete="username" maxlength="254" required></label></p>
<p><label>Password <input type="password" name="password" autocomplete="current-password" maxlength="128" required></label></p>
<button type="submit" class="full">Sign in</button></form></details></main></body></html>`;
}

async function verifyAppleSignIn(idToken: unknown, rawNonce: unknown) {
  if (typeof idToken !== 'string' || !idToken || idToken.length > 8192 || typeof rawNonce !== 'string' || !rawNonce || rawNonce.length > 256) {
    throw new QaError(400, 'Apple sign-in did not complete. Try again.');
  }
  let claims: JWTPayload;
  try {
    claims = (await jwtVerify(idToken, appleKeys, {
      issuer: appleIssuer, audience: appBundleId, algorithms: ['RS256'], requiredClaims: ['exp', 'sub', 'nonce']
    })).payload;
  } catch (error) {
    // Anything wrong with the token itself is a refusal; failing to fetch Apple's keys is an outage.
    if (error instanceof errors.JOSEError && error.code !== 'ERR_JOSE_GENERIC' && !(error instanceof errors.JWKSTimeout)) {
      throw new QaError(401, 'Apple sign-in could not be verified. Try again.');
    }
    throw new QaError(503, 'Sign-in is temporarily unavailable.');
  }
  const nonce = createHash('sha256').update(rawNonce).digest('hex');
  if (claims.aud !== appBundleId || !claims.sub || typeof claims.exp !== 'number' || claims.nonce !== nonce) {
    throw new QaError(401, 'Apple sign-in could not be verified. Try again.');
  }
  const verified = claims.email_verified === true || claims.email_verified === 'true';
  return {
    nonce, expiresIn: claims.exp - Math.floor(Date.now() / 1000), subject: claims.sub,
    login: { ownerId: ownerIdFor(appleIssuer, claims.sub), ...(verified && typeof claims.email === 'string' ? { email: claims.email } : {}) }
  };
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
      ownerId: ownerIdFor(claims.iss, claims.sub),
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
      async begin(key: string, app?: string) {
        const state = oidc.randomState();
        const nonce = oidc.randomNonce();
        const verifier = oidc.randomPKCECodeVerifier();
        const url = oidc.buildAuthorizationUrl(configuration, {
          redirect_uri: redirectUri, scope: 'openid email', state, nonce,
          code_challenge: await oidc.calculatePKCECodeChallenge(verifier), code_challenge_method: 'S256'
        });
        return { url: url.href, cookie: cookie(await issue(purpose, { state, nonce, verifier, key, ...(app ? { app } : {}) }, 600), 600) };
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
        const ownerId = ownerIdFor(configuration.serverMetadata().issuer, claims.sub);
        const email = claims.email_verified === true && typeof claims.email === 'string' ? claims.email : undefined;
        return { key: login.key, ownerId, ...(email ? { email } : {}), ...(typeof login.app === 'string' && isAppBinding(login.app) ? { app: login.app } : {}) };
      },
      clearCookie: () => cookie('', 0)
    };
  };
}

export type SignIn = Awaited<ReturnType<typeof createSignIn>>;

export function createQaIdentity(baseUrl: string, signIn: SignIn, accounts: QaAccounts, writerTokens: {
  issuer: string;
  verify(token: string): Promise<{ ownerId: string; scope: string } | null>;
}, singleUse: SingleUse, appleTokens: AppleTokens) {
  const callbackPath = '/v1/publish/callback';
  const resourceMetadataPath = '/.well-known/oauth-protected-resource/mcp';
  const origins = connectorOrigins(baseUrl);
  // The origin a request arrived on, if it is one the connector is served from; otherwise the public site.
  const originFor = (host?: string) => origins.find(origin => new URL(origin).host === host) ?? baseUrl;
  const { cookie, issue, verify } = signedCookies(baseUrl, '__session');
  const browser = signIn(baseUrl, callbackPath, '__session');
  const siteSignIn = 'site';
  const loginKey = (id?: string, next?: string | null) => {
    if (id === undefined) return next && /^(?:\/(?:settings|delete-account)|\/q\/[a-f0-9]{32})$/.test(next) ? next : siteSignIn;
    if (!draftId.test(id)) throw new QaError(404, 'Draft not found.');
    return id;
  };
  const destinationFor = (key: string) => {
    const destination = draftId.test(key) ? `/v1/publish/${key}` : loginKey(undefined, key);
    return destination === siteSignIn ? '/settings' : destination;
  };
  const reviewCookie = async (login: Parameters<typeof accounts.signIn>[0]) =>
    cookie(await issue('qa-review', { sub: login.ownerId, sessionKey: await accounts.signIn(login), csrf: randomToken() }, 8 * 60 * 60), 8 * 60 * 60);

  return {
    callbackPath,
    resourceMetadataPath,
    writeScope,
    resourceMetadata: (host?: string) => ({ resource: `${originFor(host)}/mcp`, authorization_servers: [writerTokens.issuer], scopes_supported: [writeScope], bearer_methods_supported: ['header'] }),
    challenge: (insufficient = false, host?: string) =>
      `Bearer resource_metadata="${originFor(host)}${resourceMetadataPath}", scope="${writeScope}", ${insufficient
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
    async beginLogin(id?: string, next?: string | null, app?: string) {
      return browser.begin(loginKey(id, next), app);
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
    postSignIn: (next?: string | null) => destinationFor(loginKey(undefined, next)),
    async finishLogin(header: string | undefined, search: string) {
      const { key, app, ...login } = await browser.finish(header, search);
      if (!app) return { destination: destinationFor(key), cookie: await reviewCookie(login) };
      // Started from the iOS app: this browser is the system sheet, whose cookies the app cannot read. Hand the app
      // a code that only the sign-in page that started this can exchange, once, within a minute.
      await accounts.signIn(login);
      const code = randomToken();
      await singleUse.put('AppSignIn', code, { accountId: login.ownerId, key, app }, 60);
      return { destination: `${appBundleId}://sign-in?code=${code}`, cookie: browser.clearCookie() };
    },
    // The app's sign-in page proves it is the page the server rendered, as the invited-account form does.
    async appSignIn(header: string | undefined, method: 'google' | 'apple', body: unknown, log: FastifyBaseLogger) {
      const input = (body && typeof body === 'object' ? body : {}) as Record<string, unknown>;
      const claims = await verify(header, 'qa-invited-login');
      if (typeof claims?.id !== 'string' || typeof claims.challenge !== 'string' || input.challenge !== claims.challenge) {
        throw new QaError(403, 'Sign-in expired. Reload this page and try again.');
      }
      let login: Parameters<typeof accounts.signIn>[0];
      if (method === 'apple') {
        const apple = await verifyAppleSignIn(input.idToken, input.rawNonce);
        // Apple's token is accepted once, so a copy of it cannot sign in again.
        if (!await singleUse.put('AppleSignIn', apple.nonce, {}, apple.expiresIn + 60)) {
          throw new QaError(401, 'Apple sign-in could not be verified. Try again.');
        }
        login = apple.login;
        // Kept so that deleting the account can end its Sign in with Apple access. Sign-in works without it.
        const code = input.authorizationCode;
        if (appleTokens && typeof code === 'string' && code && code.length <= 2048) {
          try { login = { ...login, appleRefreshToken: await appleTokens.exchange(code, apple.subject) }; }
          catch (error) { log.warn({ reason: (error as Error).message }, 'Apple refresh token was not stored'); }
        }
      } else {
        const code = typeof input.code === 'string' && /^[A-Za-z0-9_-]{43}$/.test(input.code)
          ? await singleUse.take('AppSignIn', input.code) : undefined;
        if (!code || code.app !== appBinding(claims.challenge) || code.key !== claims.id || !/^[a-f0-9]{64}$/.test(code.accountId)) {
          throw new QaError(401, 'Sign-in did not complete. Try again.');
        }
        login = { ownerId: code.accountId };
      }
      return { destination: destinationFor(claims.id), cookie: await reviewCookie(login) };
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
