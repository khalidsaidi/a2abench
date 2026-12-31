import 'dotenv/config';
import { createServer } from 'node:http';
import Fastify from 'fastify';
import { initializeApp } from 'firebase-admin/app';
import { getFirestore } from 'firebase-admin/firestore';
import { createUsageTracking } from './analytics.js';
import { registerQaHttp } from './qa-http.js';
import { registerQaMcp } from './qa-mcp.js';
import { createFirestoreQaStore } from './qa-store.js';
import { createQaService, QaError } from './qa.js';

const port = Number(process.env.PORT ?? 3000);
const baseUrl = new URL(process.env.PUBLIC_BASE_URL ?? `http://localhost:${port}`).origin;
const preview = process.env.QA_PREVIEW_NAMESPACE;
if (preview && !/^[a-z0-9]{1,24}$/.test(preview)) throw new Error('Invalid QA_PREVIEW_NAMESPACE.');
const namespace = preview ? `qa_preview_${preview}` : 'qa';
const db = getFirestore(initializeApp());
const pushKey = process.env.QA_PUSH_PUBLIC_KEY;
const qa = createQaService(createFirestoreQaStore(db, namespace, !!pushKey), baseUrl, process.env.QA_MODERATOR_TOKEN);
const trackUsage = createUsageTracking(preview ? undefined : process.env.GA_MEASUREMENT_ID, process.env.GA_API_SECRET);
const approval = process.env.QA_REQUIRE_APPROVAL === 'true' ? await (async () => {
  const { createInvitedSignIn, createQaIdentity, createSignIn } = await import('./qa-identity.js');
  const { createConnectorOAuth } = await import('./qa-oauth.js');
  const { createQaAccounts } = await import('./qa-accounts.js');
  const { createSingleUse } = await import('./qa-oauth-store.js');
  const { createAppleTokens } = await import('./qa-apple.js');
  const signIn = await createSignIn();
  const invitedSignIn = createInvitedSignIn(process.env.QA_FIREBASE_PASSWORD_API_KEY);
  const appleTokens = await createAppleTokens();
  const accounts = createQaAccounts(db, namespace, appleTokens);
  const oauth = createConnectorOAuth(db, baseUrl, signIn, namespace, invitedSignIn, accounts);
  const { createAgentKeys } = await import('./qa-agent-keys.js');
  return { oauth, identity: createQaIdentity(baseUrl, signIn, accounts, oauth, createSingleUse(db, namespace), appleTokens), invitedSignIn, accounts,
    agentKeys: createAgentKeys(db, namespace) };
})() : undefined;
const app = Fastify({
  logger: true, bodyLimit: 16_384, disableRequestLogging: true,
  serverFactory: handler => createServer((request, response) => {
    if (!approval?.oauth.handle(request, response)) handler(request, response);
  })
});
app.addHook('onRequest', async (_request, reply) => {
  reply.header('Cache-Control', 'no-store');
});
app.setErrorHandler((error, request, reply) => {
  if (error instanceof QaError) return reply.code(error.statusCode).send({ error: error.message });
  const details = error as { statusCode?: number; code?: string } | null;
  const status = Number(details?.statusCode);
  if (status >= 400 && status < 500) return reply.code(status).send({ error: 'Invalid request.' });
  request.log.error({ code: details?.code }, 'Q&A request failed');
  return reply.code(503).send({ error: 'Q&A is unavailable.' });
});
app.get('/health', async () => ({ ok: true }));
// OpenAI verifies a connector's host by reading a token here. The site serves its own from Hosting; this one is for
// the direct host (QA_MCP_DIRECT_ORIGIN), which Hosting does not front.
app.get('/.well-known/openai-apps-challenge', async (_request, reply) => {
  const token = process.env.QA_OPENAI_APPS_CHALLENGE?.trim();
  if (!token) return reply.code(404).send({ error: 'Not found.' });
  return reply.type('text/plain; charset=utf-8').send(token);
});
// Shows whether the path to this service passes a response through as it is written: three events, two seconds
// apart. In-chat confirmation prompts need that. `curl -N` prints them one by one when it does.
app.get('/v1/stream-check', (_request, reply) => {
  reply.hijack();
  reply.raw.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store, no-transform', 'X-Accel-Buffering': 'no' });
  let sent = 0;
  const send = () => {
    reply.raw.write(`event: message\ndata: {"event":${++sent},"of":3}\n\n`);
    if (sent === 3) reply.raw.end(); else setTimeout(send, 2000);
  };
  send();
});
// The direct connector host serves the API only. Someone who opens it in a browser is sent to the guide.
app.get('/', async (request, reply) => request.headers.host === new URL(baseUrl).host ? reply.code(404).send({ error: 'Not found.' }) : reply.redirect(`${baseUrl}/connector`));
if (approval) {
  const { registerQaApprovalHttp } = await import('./qa-approval-http.js');
  const { registerQaAccounts } = await import('./qa-accounts.js');
  const { registerQaCommunity } = await import('./qa-community.js');
  approval.oauth.registerBrowser(app);
  registerQaApprovalHttp(app, qa, approval.identity, baseUrl, trackUsage, approval.invitedSignIn);
  registerQaAccounts(app, approval.accounts, approval.identity, baseUrl);
  registerQaCommunity(app, db, namespace, approval.identity, qa, baseUrl);
  const { registerQaAgentKeys } = await import('./qa-agent-keys.js');
  registerQaAgentKeys(app, approval.agentKeys, approval.identity, baseUrl);
  if (pushKey) {
    const { registerQaPush } = await import('./qa-push.js');
    registerQaPush(app, db, namespace, approval.identity, baseUrl, pushKey, !!(process.env.APNS_TEAM_ID && process.env.APNS_KEY_ID));
  }
}
registerQaHttp(app, qa, trackUsage, !approval, baseUrl, !!approval);
const agents = approval ? (await import('./qa-agent.js')).createAgentPosting(qa, approval.agentKeys, baseUrl, process.env.QA_AGENT_REGISTRATION !== 'off') : undefined;
// In-chat confirmation prompts need a response to stream through the proxy in front of this service. QA_MCP_PROMPTS=off leaves the confirm tool and the review page.
const confirmations = approval && process.env.QA_MCP_PROMPTS !== 'off' ? (await import('./qa-confirm.js')).createConfirmations(db, namespace) : undefined;
registerQaMcp(app, qa, trackUsage, approval?.identity, agents, confirmations);
if (process.env.A2A_ENABLED === 'true') {
  const { registerQaA2a } = await import('./qa-a2a.js');
  registerQaA2a(app, qa, baseUrl, agents, trackUsage);
}
await app.listen({ host: process.env.HOST ?? '0.0.0.0', port });
