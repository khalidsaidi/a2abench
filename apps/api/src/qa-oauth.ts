import type { IncomingMessage, ServerResponse } from 'node:http';
import type { FastifyInstance } from 'fastify';
import type { Firestore } from 'firebase-admin/firestore';
import Provider, { errors } from 'oidc-provider';
import { connectorOrigins, flowBrand, flowStyle, renderSignIn, setting, type InvitedSignIn, type SignIn, writeScope } from './qa-identity.js';
import { createOAuthStorage } from './qa-oauth-store.js';
import type { QaAccounts } from './qa-accounts.js';
import { QaError } from './qa.js';

const connectPath = '/oauth/connect';
const callbackPath = `${connectPath}/callback`;
const publicCallbackPath = '/v1/connect/callback';
const day = 24 * 3600;
const grantLifetime = 30 * day;
const escape = (value: string) => value.replace(/[&<>"']/g, symbol =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[symbol] ?? symbol);

export function createConnectorOAuth(db: Firestore, baseUrl: string, signIn: SignIn, namespace: string, invitedSignIn: InvitedSignIn, accounts: QaAccounts) {
  const origin = new URL(setting('QA_CONNECTOR_ISSUER'));
  const issuer = origin.origin;
  const secure = origin.protocol === 'https:';
  if (origin.pathname !== '/' || origin.search || origin.hash || origin.username || origin.password ||
      (!secure && !['127.0.0.1', 'localhost'].includes(origin.hostname))) {
    throw new Error('QA_CONNECTOR_ISSUER must be an HTTPS origin, or localhost for testing.');
  }
  const resource = `${baseUrl}/mcp`;
  // Every address the connector is served from is a resource a token can be issued for.
  const resources = new Set(connectorOrigins(baseUrl).map(origin => `${origin}/mcp`));
  const authorizePath = '/oauth/authorize';
  const registerPath = '/oauth/register';
  const browser = signIn(issuer, callbackPath, 'a2abench-connector-login',
    issuer === baseUrl ? undefined : `${baseUrl}${publicCallbackPath}`);
  const allowedOrigins = new Set(setting('QA_OAUTH_REDIRECT_ORIGINS').split(',').map(value => {
    const url = new URL(value.trim());
    if (url.protocol !== 'https:' && (secure || url.protocol !== 'http:' || !['127.0.0.1', 'localhost'].includes(url.hostname))) {
      throw new Error('OAuth callback origins must use HTTPS, except when testing on localhost.');
    }
    return url.origin;
  }));
  const provider = new Provider(issuer, {
    adapter: createOAuthStorage(db, namespace),
    jwks: JSON.parse(setting('QA_OAUTH_JWKS')),
    cookies: { keys: [setting('QA_SESSION_SECRET')], short: { sameSite: 'lax' }, long: { sameSite: 'lax' } },
    routes: {
      authorization: authorizePath, token: '/oauth/token', registration: registerPath,
      jwks: '/oauth/jwks', revocation: '/oauth/revoke', end_session: '/oauth/logout'
    },
    clientAuthMethods: ['none', 'client_secret_basic', 'client_secret_post'],
    scopes: ['openid', 'offline_access', writeScope],
    discovery: { service_documentation: `${baseUrl}/connector` },
    pkce: { required: () => true },
    ttl: { AccessToken: 3600, AuthorizationCode: 120, Grant: grantLifetime, Interaction: 600,
      RefreshToken: grantLifetime, Session: 8 * 3600 },
    // A client that omits grant_types on registration can still renew its connection.
    clientDefaults: { grant_types: ['authorization_code', 'refresh_token'] },
    // MCP clients often request only the resource scope. A connection must not end with the first access token
    // or with the browser session that approved it, so renewal does not depend on offline_access.
    issueRefreshToken: async (_context, client) => client.grantTypeAllowed('refresh_token'),
    expiresWithSession: async () => false,
    // Reusing a rotated refresh token revokes the whole connection, and a retried request reuses one. Rotate
    // late in a token's life instead of on every use, so a lost response does not disconnect the client.
    rotateRefreshToken: context => (context.oidc.entities.RefreshToken?.ttlPercentagePassed() ?? 0) >= 70,
    features: {
      devInteractions: { enabled: false },
      registration: { enabled: true, issueRegistrationAccessToken: false },
      revocation: { enabled: true },
      userinfo: { enabled: false },
      resourceIndicators: {
        enabled: true,
        defaultResource: () => resource,
        useGrantedResource: () => true,
        getResourceServerInfo(_context, target) {
          if (!resources.has(target)) throw new errors.InvalidTarget('This issuer only serves A2ABench MCP.');
          return { scope: writeScope, audience: target, accessTokenFormat: 'opaque' };
        }
      }
    },
    extraClientMetadata: {
      properties: ['a2abench_client_policy'],
      validator(_context, _key, _value, client) {
        const redirects = client.redirect_uris ?? [];
        if (!redirects.length || redirects.length > 8 || redirects.some(value => {
          const redirect = new URL(value);
          return !allowedOrigins.has(redirect.origin) || (redirect.protocol !== 'https:' &&
            (secure || !['127.0.0.1', 'localhost'].includes(redirect.hostname)));
        })) throw new errors.InvalidClientMetadata('Use a registered MCP client callback.');
        if (client.jwks_uri || client.sector_identifier_uri || (Array.isArray(client.request_uris) && client.request_uris.length)) {
          throw new errors.InvalidClientMetadata('External client URL metadata is not accepted.');
        }
      }
    },
    interactions: { url: () => connectPath },
    async findAccount(_context, accountId) {
      if (!/^[a-f0-9]{64}$/.test(accountId)) return undefined;
      return { accountId, async claims() { return { sub: accountId }; } };
    },
    renderError(context) {
      context.set('Content-Security-Policy', "default-src 'none'; frame-ancestors 'none'; base-uri 'none'");
      context.type = 'text/plain';
      context.body = 'Could not connect to A2ABench. Return to your client and try again.';
    }
  });
  provider.proxy = true;
  // A connection in use stays connected: each renewal moves the grant's expiry forward with the refresh token's.
  provider.use(async (context, next) => {
    await next();
    const grant = context.oidc?.entities.Grant;
    if (context.oidc?.route !== 'token' || context.status !== 200 || context.oidc.params?.grant_type !== 'refresh_token' ||
        !grant?.exp || grant.exp - Math.floor(Date.now() / 1000) > grantLifetime - day) return;
    try {
      grant.exp = Math.floor(Date.now() / 1000) + grantLifetime;
      await grant.save();
    } catch (error) {
      console.error('Could not extend an OAuth grant.', error);
    }
  });
  const serve = provider.callback();
  let registrationWindow = { minute: -1, count: 0 };

  const sameHost = (request: IncomingMessage) => request.headers.host === origin.host;
  const details = async (request: IncomingMessage, response: ServerResponse) => {
    try { return await provider.interactionDetails(request, response); }
    catch (error) {
      if (error instanceof errors.SessionNotFound) throw new QaError(400, 'This connection request was already completed or has expired. Return to your MCP client. If it is not connected, start the connection from there again.');
      throw error;
    }
  };

  return {
    issuer,
    handle(request: IncomingMessage, response: ServerResponse) {
      const path = request.url?.split('?')[0];
      if (!path || path === connectPath || path === callbackPath ||
          !(path.startsWith('/oauth/') || path === '/.well-known/oauth-authorization-server' || path === '/.well-known/openid-configuration')) return false;
      if (!sameHost(request)) {
        response.writeHead(404).end();
        return true;
      }
      if (path === registerPath && request.method === 'POST') {
        const minute = Math.floor(Date.now() / 60_000);
        if (registrationWindow.minute !== minute) registrationWindow = { minute, count: 0 };
        if (++registrationWindow.count > 30) {
          response.writeHead(429, { 'Retry-After': '60', 'Cache-Control': 'no-store' }).end();
          return true;
        }
      }
      request.headers['x-forwarded-proto'] = secure ? 'https' : 'http';
      request.headers['x-forwarded-host'] = origin.host;
      void serve(request, response);
      return true;
    },
    async verify(value: string) {
      if (!/^[A-Za-z0-9_-]{20,250}$/.test(value)) return null;
      const token = await provider.AccessToken.find(value);
      if (!token || token.isSenderConstrained() || typeof token.aud !== 'string' || !resources.has(token.aud) || !/^[a-f0-9]{64}$/.test(token.accountId)) return null;
      return { ownerId: token.accountId, scope: token.scope ?? '' };
    },
    registerBrowser(app: FastifyInstance) {
      if (issuer !== baseUrl) {
        app.get(publicCallbackPath, async (request, reply) => {
          const params = new URL(request.url, baseUrl).searchParams;
          if (!params.get('state') || !(params.get('code') || params.get('error'))) {
            throw new QaError(400, 'Invalid sign-in callback.');
          }
          const destination = new URL(callbackPath, issuer);
          for (const key of ['state', 'code', 'error', 'error_description', 'iss']) {
            const value = params.get(key);
            if (value) destination.searchParams.set(key, value);
          }
          return reply.header('Referrer-Policy', 'no-referrer').redirect(destination.href);
        });
      }
      app.register(async routes => {
        routes.addContentTypeParser('application/x-www-form-urlencoded', { parseAs: 'string' },
          (_request, body, done) => done(null, new URLSearchParams(body as string)));
        routes.addHook('onRequest', async (request, reply) => {
          if (!sameHost(request.raw)) throw new QaError(404, 'Not found.');
          reply.header('Referrer-Policy', 'same-origin').header('X-Content-Type-Options', 'nosniff')
            .header('Content-Security-Policy', `default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'self' ${[...allowedOrigins].join(' ')}`);
        });
        routes.get(connectPath, async (request, reply) => {
          const interaction = await details(request.raw, reply.raw);
          if (interaction.prompt.name === 'login') {
            if (invitedSignIn && new URL(request.url, issuer).searchParams.get('method') !== 'google') {
              return reply.type('text/html; charset=utf-8').send(renderSignIn(connectPath, interaction.uid));
            }
            const login = await browser.begin(interaction.uid);
            return reply.header('Set-Cookie', login.cookie).redirect(login.url);
          }
          if (interaction.prompt.name !== 'consent') throw new QaError(400, 'Could not connect this MCP client.');
          const client = typeof interaction.params.client_id === 'string' ? await provider.Client.find(interaction.params.client_id) : undefined;
          if (!client) throw new QaError(400, 'Unknown MCP client.');
          return reply.type('text/html; charset=utf-8').send(`<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Connect to A2ABench</title>${flowStyle}<main>${flowBrand}<h1>Connect to A2ABench</h1>
<p>Allow <strong>${escape(client.clientName ?? 'this MCP client')}</strong> to prepare private A2ABench drafts for your account?</p>
<p>Only you can review and publish a post on A2ABench. The connector does not get your sign-in credentials, contacts or files.</p>
<form method="post" action="${connectPath}"><input type="hidden" name="interaction" value="${escape(interaction.uid)}">
<div class="actions"><button name="decision" value="allow" class="primary">Connect</button><button name="decision" value="cancel">Cancel</button></div></form></main></html>`);
        });
        routes.get(callbackPath, async (request, reply) => {
          const interaction = await details(request.raw, reply.raw);
          const login = await browser.finish(request.headers.cookie, new URL(request.url, issuer).search);
          if (interaction.prompt.name !== 'login' || interaction.uid !== login.key) throw new QaError(400, 'Connection changed. Try again.');
          await accounts.signIn({ ownerId: login.ownerId, ...(login.email ? { email: login.email } : {}) });
          const resume = await provider.interactionResult(request.raw, reply.raw, {
            login: { accountId: login.ownerId }
          }, { mergeWithLastSubmission: false });
          return reply.header('Set-Cookie', browser.clearCookie()).redirect(resume, 303);
        });
        routes.post<{ Body: URLSearchParams }>(connectPath, async (request, reply) => {
          if (request.headers.origin !== issuer || !(request.body instanceof URLSearchParams)) {
            throw new QaError(403, 'Open the A2ABench connection page before continuing.');
          }
          const interaction = await details(request.raw, reply.raw);
          const { prompt, session, params } = interaction;
          const decision = request.body.get('decision');
          if (invitedSignIn && prompt.name === 'login' && decision === 'sign-in' && request.body.get('challenge') === interaction.uid) {
            const login = await invitedSignIn(request.body);
            if (!login) return reply.code(401).type('text/html; charset=utf-8')
              .send(renderSignIn(connectPath, interaction.uid, 'Email or password is incorrect.'));
            await accounts.signIn(login);
            return reply.redirect(await provider.interactionResult(request.raw, reply.raw, {
              login: { accountId: login.ownerId }
            }, { mergeWithLastSubmission: false }), 303);
          }
          if (request.body.get('interaction') !== interaction.uid || prompt.name !== 'consent' ||
              !session?.accountId || typeof params.client_id !== 'string') throw new QaError(400, 'Connection expired. Try again.');
          if (decision === 'cancel') {
            return reply.redirect(await provider.interactionResult(request.raw, reply.raw, {
              error: 'access_denied', error_description: 'You cancelled the A2ABench connection.'
            }), 303);
          }
          if (decision !== 'allow') throw new QaError(400, 'Choose Connect or Cancel.');
          const existing = interaction.grantId ? await provider.Grant.find(interaction.grantId) : undefined;
          const grant = existing ?? new provider.Grant({ accountId: session.accountId, clientId: params.client_id });
          const scopes = prompt.details.missingOIDCScope;
          if (Array.isArray(scopes)) grant.addOIDCScope(scopes.filter(scope => scope === 'openid' || scope === 'offline_access' || scope === writeScope));
          const missing = prompt.details.missingResourceScopes as Record<string, string[]> | undefined;
          for (const target of resources) if (missing?.[target]?.includes(writeScope)) grant.addResourceScope(target, writeScope);
          const grantId = await grant.save();
          return reply.redirect(await provider.interactionResult(request.raw, reply.raw, { consent: { grantId } }), 303);
        });
      });
    }
  };
}
