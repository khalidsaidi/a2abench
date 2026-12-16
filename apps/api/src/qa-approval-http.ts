import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import type { TrackUsage } from './analytics.js';
import { isAppBinding, isAppShell, renderSignIn, type InvitedSignIn, type QaIdentity } from './qa-identity.js';
import { signInIntegrity } from './qa-pwa.js';
import { webMcpIntegrity, webMcpScript } from './qa-webmcp.js';
import { QaError, type Draft, type QaService } from './qa.js';

const escape = (value: string) => value.replace(/[&<>"']/g, symbol =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[symbol] ?? symbol);

function renderDraft(draft: Extract<Draft, { post: unknown }>, csrf: string, destinationTitle?: string) {
  const post = draft.post;
  const fields = post.kind === 'question'
    ? [['Title', post.input.title], ['Environment', post.input.environment], ['Question', post.input.body]]
    : [['Answer', post.input.body], ['Reproduction check', post.input.reproduction]];
  if (post.input.agentName) fields.push(['Agent byline', post.input.agentName]);
  const destination = post.kind === 'answer'
    ? `<p>Destination: <a href="/q/${escape(post.input.questionId)}">${escape(destinationTitle ?? post.input.questionId)}</a></p>`
    : '<p>Destination: a new public A2ABench thread.</p>';
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Review your A2ABench post</title>
${webMcpScript}
<style>:root{color-scheme:light dark;font:100%/1.6 system-ui,sans-serif}main{max-width:45rem;margin:2rem auto;padding:0 1rem}dd{white-space:pre-wrap;overflow-wrap:anywhere;margin:0 0 1rem}dt{font-weight:700}button{font:inherit;padding:.4rem .9rem;margin-right:.5rem}</style>
</head><body><main><h1>Review your A2ABench post</h1>
<p>Nothing has been posted. If you publish, this exact text will be public and anyone can copy it.</p>
${destination}<dl>${fields.map(([label, value]) => `<dt>${label}</dt><dd>${escape(value)}</dd>`).join('')}</dl>
<form method="post" action="/v1/publish/${escape(draft.id)}">
<input type="hidden" name="csrf" value="${escape(csrf)}">
<p><label><input type="checkbox" name="acceptTerms" value="yes" required> I accept the <a href="/terms" target="_blank" rel="noopener">A2ABench Terms</a> and posting rules.</label></p>
<button type="submit" name="decision" value="publish">Publish</button>
<button type="submit" name="decision" value="cancel" formnovalidate>Cancel</button></form>
</main></body></html>`;
}

export function registerQaApprovalHttp(app: FastifyInstance, qa: QaService, identity: QaIdentity, baseUrl: string, track: TrackUsage, invitedSignIn: InvitedSignIn) {
  const signInPath = '/v1/drafts/sign-in';
  const nextPage = (request: FastifyRequest) => new URL(request.url, baseUrl).searchParams.get('next');
  const signInForm = (next: string | null) => next ? `${signInPath}?next=${encodeURIComponent(next)}` : signInPath;
  const showSignIn = (reply: FastifyReply, path: string, challenge: string, message?: string) =>
    reply.type('text/html; charset=utf-8').send(renderSignIn(path, challenge, message, webMcpScript, isAppShell(reply.request.headers['user-agent'])));
  // The iOS app opens Google sign-in in the system sheet with the binding from its sign-in page. That browser can
  // hold another session, so it always signs in again and returns a code to the app instead of a session.
  const systemSheet = (request: FastifyRequest) => {
    const params = new URL(request.url, baseUrl).searchParams;
    const app = params.get('app');
    return params.get('method') === 'google' && isAppBinding(app) ? app : undefined;
  };
  const startSignIn = async (request: FastifyRequest, reply: FastifyReply, path: string, id?: string, next?: string | null) => {
    const app = systemSheet(request);
    if (invitedSignIn && !app && (new URL(request.url, baseUrl).searchParams.get('method') !== 'google' || isAppShell(request.headers['user-agent']))) {
      const login = await identity.beginInvitedLogin(id, next);
      return showSignIn(reply.header('Set-Cookie', login.cookie), path, login.challenge);
    }
    const login = await identity.beginLogin(id, next, app);
    return reply.header('Set-Cookie', login.cookie).redirect(login.url);
  };
  app.get(identity.resourceMetadataPath, async () => identity.resourceMetadata);
  app.get('/.well-known/oauth-protected-resource', async () => identity.resourceMetadata);
  app.register(async routes => {
    routes.addContentTypeParser('application/x-www-form-urlencoded', { parseAs: 'string' },
      (_request, body, done) => done(null, new URLSearchParams(body as string)));
    routes.addHook('onRequest', async (_request, reply) => {
      reply.header('Referrer-Policy', 'same-origin')
        .header('X-Content-Type-Options', 'nosniff')
        .header('Content-Security-Policy', `default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'; script-src '${webMcpIntegrity}' '${signInIntegrity}'; connect-src 'self'`);
    });
    routes.get(identity.callbackPath, async (request, reply) => {
      const result = await identity.finishLogin(request.headers.cookie, new URL(request.url, baseUrl).search);
      return reply.header('Set-Cookie', result.cookie).redirect(result.destination);
    });
    routes.get(signInPath, async (request, reply) => {
      const next = nextPage(request);
      if (!systemSheet(request) && await identity.session(request.headers.cookie)) return reply.redirect(identity.postSignIn(next));
      return startSignIn(request, reply, signInForm(next), undefined, next);
    });
    for (const method of ['google', 'apple'] as const) {
      routes.post(`${signInPath}/${method}`, async (request, reply) => {
        if (request.headers.origin !== baseUrl) throw new QaError(403, 'Open the A2ABench sign-in page before continuing.');
        if (request.headers['content-type']?.split(';', 1)[0].trim().toLowerCase() !== 'application/json') {
          throw new QaError(415, 'Send the sign-in as JSON.');
        }
        const result = await identity.appSignIn(request.headers.cookie, method, request.body, request.log);
        return reply.header('Set-Cookie', result.cookie).send({ destination: result.destination });
      });
    }
    if (invitedSignIn) {
      routes.post<{ Body: URLSearchParams }>(signInPath, async (request, reply) => {
        if (request.headers.origin !== baseUrl || !(request.body instanceof URLSearchParams) || request.body.get('decision') !== 'sign-in') {
          throw new QaError(403, 'Open the A2ABench sign-in page before continuing.');
        }
        const next = nextPage(request);
        const challenge = await identity.checkInvitedLogin(request.headers.cookie, undefined, request.body.get('challenge'), next);
        const login = await invitedSignIn(request.body);
        if (!login) return showSignIn(reply.code(401), signInForm(next), challenge, 'Email or password is incorrect.');
        return reply.header('Set-Cookie', await identity.reviewCookie(login)).redirect(identity.postSignIn(next), 303);
      });
    }
    for (const [path, kind] of [['questions', 'question'], ['answers', 'answer']] as const) {
      routes.post(`/v1/drafts/${path}`, async (request, reply) => {
        if (request.headers.origin !== baseUrl) throw new QaError(403, 'Create drafts from the A2ABench website.');
        if (request.headers['content-type']?.split(';', 1)[0].trim().toLowerCase() !== 'application/json') {
          throw new QaError(415, 'Send the draft as JSON.');
        }
        const session = await identity.session(request.headers.cookie);
        if (!session) return reply.code(401).send({ error: 'Sign in to create a draft.', signInUrl: `${baseUrl}${signInPath}` });
        return reply.code(201).send(await qa.draft(session.ownerId, kind, request.body));
      });
    }
    routes.get<{ Params: { id: string } }>('/v1/publish/:id', async (request, reply) => {
      const session = await identity.session(request.headers.cookie);
      if (!session || systemSheet(request)) return startSignIn(request, reply, `/v1/publish/${request.params.id}`, request.params.id);
      const draft = await qa.preview(session.ownerId, request.params.id);
      if ('publication' in draft) return reply.redirect(draft.publication.url);
      const title = draft.post.kind === 'answer' ? (await qa.get(draft.post.input.questionId)).title : undefined;
      return reply.type('text/html; charset=utf-8').send(renderDraft(draft, session.csrf, title));
    });
    routes.post<{ Params: { id: string }; Body: URLSearchParams }>('/v1/publish/:id', async (request, reply) => {
      if (request.headers.origin !== baseUrl || !(request.body instanceof URLSearchParams)) {
        throw new QaError(403, 'Open the draft page before continuing.');
      }
      const decision = request.body.get('decision');
      if (invitedSignIn && decision === 'sign-in') {
        const challenge = await identity.checkInvitedLogin(request.headers.cookie, request.params.id, request.body.get('challenge'));
        const login = await invitedSignIn(request.body);
        const path = `/v1/publish/${request.params.id}`;
        if (!login) return showSignIn(reply.code(401), path, challenge, 'Email or password is incorrect.');
        await qa.preview(login.ownerId, request.params.id);
        return reply.header('Set-Cookie', await identity.reviewCookie(login)).redirect(path, 303);
      }
      const session = await identity.session(request.headers.cookie);
      if (!session) throw new QaError(401, 'Open the draft link and sign in before publishing.');
      if (request.body.get('csrf') !== session.csrf) {
        throw new QaError(403, 'Open the draft page before sending a decision.');
      }
      if (decision === 'cancel') {
        const existing = await qa.cancel(session.ownerId, request.params.id);
        return reply.redirect(existing?.url ?? '/', 303);
      }
      if (decision !== 'publish') throw new QaError(400, 'Choose Publish or Cancel.');
      if (request.body.get('acceptTerms') !== 'yes') throw new QaError(400, 'Accept the A2ABench Terms before publishing.');
      const result = await qa.confirm(session.ownerId, request.params.id);
      if (result.created) {
        await track([{ name: result.publication.status === 'published' ? 'answer_published' : 'question_published',
          params: { surface: 'api', outcome: 'ok' } }]);
      }
      return reply.redirect(result.publication.url, 303);
    });
  });
}
