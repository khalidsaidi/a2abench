// End-to-end check of the reviewed connector's three ways to confirm a post, against an in-memory store and two
// server instances behind a round-robin proxy. Not part of the build.
import assert from 'node:assert/strict';
import { createServer, request as httpRequest } from 'node:http';
import Fastify from 'fastify';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { ElicitRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { db, table } from './fake-firestore.mts';

process.env.QA_MCP_PROMPT_WAIT_MS = '2500';
const { createQaService, QaError } = await import('./src/qa.js');
const { createFirestoreQaStore } = await import('./src/qa-store.js');
const { registerQaMcp } = await import('./src/qa-mcp.js');
const { createConfirmations } = await import('./src/qa-confirm.js');

const publicPort = 48760;
const baseUrl = `http://localhost:${publicPort}`;
const alice = 'a'.repeat(64), bob = 'b'.repeat(64);
table('qa_accounts').set(alice, { sessionKey: 's' });
table('qa_accounts').set(bob, { sessionKey: 's' });
const identity: any = {
  writeScope: 'a2abench:write',
  challenge: () => 'Bearer error="invalid_token"',
  async requireWriter(authorization?: string) {
    const owner = /^Bearer tok-([a-f0-9]{64})$/.exec(authorization ?? '')?.[1];
    if (!owner) throw new QaError(401, 'Sign in to prepare a post.');
    return owner;
  }
};
// Two instances that share only the database, as on Cloud Run.
const served: number[] = [];
for (const port of [48761, 48762]) {
  const app = Fastify({ bodyLimit: 16_384 });
  app.setErrorHandler((error: any, _request, reply) => reply.code(error instanceof QaError ? error.statusCode : 500).send({ error: error.message }));
  app.addHook('onRequest', async () => { served.push(port); });
  registerQaMcp(app, createQaService(createFirestoreQaStore(db, 'qa', false), baseUrl), async () => {}, identity, undefined, createConfirmations(db, 'qa'));
  await app.listen({ port, host: '127.0.0.1' });
}
let turn = 0;
createServer((incoming, outgoing) => {
  const upstream = httpRequest({ host: '127.0.0.1', port: [48761, 48762][turn++ % 2], path: incoming.url, method: incoming.method, headers: incoming.headers }, response => {
    outgoing.writeHead(response.statusCode ?? 502, response.headers);
    response.pipe(outgoing);
  });
  incoming.pipe(upstream);
}).listen(publicPort, '127.0.0.1');

const connect = async (owner: string | undefined, answer?: (message: string) => Promise<unknown>) => {
  const client = new Client({ name: 'check', version: '1' }, answer ? { capabilities: { elicitation: {} } } : undefined);
  const prompts: string[] = [];
  if (answer) client.setRequestHandler(ElicitRequestSchema, async ({ params }) => { prompts.push(params.message); return answer(params.message) as any; });
  const transport = new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp`), { requestInit: { headers: owner ? { Authorization: `Bearer tok-${owner}` } : {} } });
  await client.connect(transport);
  return { client, prompts, sessionId: transport.sessionId };
};
const text = (result: any) => result.content[0].text as string;
const question = (n: number) => ({ title: `Linker fails with error L${n} on target ${n}`, body: `Expected the link step to pass, but target ${n} fails with error L${n}.`, environment: 'clang 18 on Linux' });
const results: string[] = [];
const ok = (label: string) => { results.push(`PASS  ${label}`); };

// 1. A client that cannot show prompts: draft, then the confirm tool. The review link is still returned.
const plain = await connect(alice);
assert.equal(plain.sessionId, undefined, 'no session for a client without prompts');
assert.deepEqual((await plain.client.listTools()).tools.map(tool => tool.name), ['search_questions', 'get_question', 'ask_question', 'submit_answer', 'publish_draft']);
const drafted = JSON.parse(text(await plain.client.callTool({ name: 'ask_question', arguments: question(1) })));
assert.equal(drafted.status, 'draft');
assert.equal(drafted.approvalUrl, `${baseUrl}/v1/publish/${drafted.id}`);
assert.match(drafted.next, /publish_draft/);
assert.equal(table('qa_threads').size, 0, 'a draft is not public');
let refused: any = await plain.client.callTool({ name: 'publish_draft', arguments: { draftId: drafted.id } });
assert.equal(refused.isError, true, 'approval must be stated');
refused = await (await connect(bob)).client.callTool({ name: 'publish_draft', arguments: { draftId: drafted.id, userApproved: true } });
assert.match(text(refused), /Draft not found/, "another account cannot publish it");
const unsigned = await fetch(`${baseUrl}/mcp`, { method: 'POST', headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
  body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'publish_draft', arguments: { draftId: drafted.id, userApproved: true } } }) });
assert.equal(unsigned.status, 401);
const published = JSON.parse(text(await plain.client.callTool({ name: 'publish_draft', arguments: { draftId: drafted.id, userApproved: true } })));
assert.equal(published.status, 'unanswered');
assert.equal(table('qa_threads').get(published.id).ownerId, alice);
assert.deepEqual(JSON.parse(text(await plain.client.callTool({ name: 'publish_draft', arguments: { draftId: drafted.id, userApproved: true } }))), published, 'publishing twice gives the same post');
assert.equal(table('qa_threads').size, 1);
ok('without prompts: the draft is published by the confirm tool, only by its owner, only with approval stated');

// 2. A client that can show prompts: the person says yes in the chat and the post is published.
served.length = 0;
const yes = await connect(alice, async () => ({ action: 'accept', content: { publish: true } }));
assert.match(yes.sessionId ?? '', /^[A-Za-z0-9_-]{32}$/);
const confirmed = JSON.parse(text(await yes.client.callTool({ name: 'ask_question', arguments: question(2) })));
assert.equal(confirmed.status, 'unanswered');
assert.match(confirmed.confirmedBy, /in the chat/);
assert.equal(table('qa_threads').get(confirmed.id).title, question(2).title);
assert.equal(yes.prompts.length, 1);
assert.match(yes.prompts[0], /Publish this question publicly on A2ABench\?[\s\S]*Linker fails with error L2 on target 2[\s\S]*clang 18 on Linux/);
assert.ok(new Set(served).size === 2, 'both instances took part, so the answer crossed instances');
const answered = JSON.parse(text(await yes.client.callTool({ name: 'submit_answer', arguments: { questionId: confirmed.id, body: 'Add the missing library to the link line.', reproduction: 'Link target 2 again; expect no error L2.' } })));
assert.equal(answered.status, 'published');
assert.match(yes.prompts[1], /Publish this answer[\s\S]*On the thread: Linker fails with error L2 on target 2/);
assert.equal(table('qa_threads').get(confirmed.id).answers.length, 1);
ok('with prompts: the person is shown the exact text in the chat, says yes, and it is published, across two instances');

// 3. They say no: nothing is published and the draft is gone.
const before = table('qa_threads').size;
const no = await connect(alice, async () => ({ action: 'decline' }));
const declined = JSON.parse(text(await no.client.callTool({ name: 'ask_question', arguments: question(3) })));
assert.equal(declined.status, 'cancelled');
assert.equal(table('qa_threads').size, before);
assert.equal([...table('qa_drafts').values()].filter(draft => draft.post?.input?.title === question(3).title).length, 0);
const unticked = await connect(alice, async () => ({ action: 'accept', content: { publish: false } }));
assert.equal(JSON.parse(text(await unticked.client.callTool({ name: 'ask_question', arguments: question(4) }))).status, 'cancelled');
assert.equal(table('qa_threads').size, before);
ok('declining in the chat publishes nothing and discards the draft');

// 4. They do not answer in time: the draft stays and the other two ways still work.
const slow = await connect(alice, () => new Promise(resolve => setTimeout(() => resolve({ action: 'accept', content: { publish: true } }), 4000)));
const waiting = JSON.parse(text(await slow.client.callTool({ name: 'ask_question', arguments: question(5) })));
assert.equal(waiting.status, 'draft');
assert.match(waiting.note, /has not confirmed in the chat/);
assert.equal(table('qa_threads').size, before);
await new Promise(resolve => setTimeout(resolve, 2500));
assert.equal(table('qa_threads').size, before + 1, 'a late yes still publishes');
assert.equal(JSON.parse(text(await slow.client.callTool({ name: 'publish_draft', arguments: { draftId: waiting.id, userApproved: true } }))).status, 'unanswered', 'and the confirm tool reports the same post');
assert.equal(table('qa_threads').size, before + 1);
ok('no answer in time leaves a draft; a late yes still publishes, once');

// 4b. A client that closes the unanswered prompt with a refusal after the call returned does not delete the draft,
// and closing the prompt without choosing keeps it too.
const late = await connect(alice, () => new Promise(resolve => setTimeout(() => resolve({ action: 'decline' }), 3200)));
const kept = JSON.parse(text(await late.client.callTool({ name: 'ask_question', arguments: question(7) })));
assert.equal(kept.status, 'draft');
await new Promise(resolve => setTimeout(resolve, 1500));
assert.equal(JSON.parse(text(await late.client.callTool({ name: 'publish_draft', arguments: { draftId: kept.id, userApproved: true } }))).status, 'unanswered', 'the draft survived the late refusal');
const closing = await connect(alice, async () => ({ action: 'cancel' }));
const dismissed = JSON.parse(text(await closing.client.callTool({ name: 'ask_question', arguments: question(8) })));
assert.equal(dismissed.status, 'draft', 'closing the prompt keeps the draft');
ok('a refusal sent after the wait ended, or closing the prompt, keeps the draft');

// 5. Nobody can answer a prompt for someone else, and bad input is refused before any prompt.
const foreign = await fetch(`${baseUrl}/mcp`, { method: 'POST', headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream', authorization: `Bearer tok-${bob}` },
  body: JSON.stringify({ jsonrpc: '2.0', id: `a2abench-confirm-${waiting.id}`, result: { action: 'accept', content: { publish: true } } }) });
assert.equal(foreign.status, 404, "another account's yes is refused");
const invalid = await connect(alice, async () => ({ action: 'accept', content: { publish: true } }));
refused = await invalid.client.callTool({ name: 'ask_question', arguments: { ...question(6), body: 'Write to me at someone@example.invalid about error L6 please.' } });
assert.match(text(refused), /Remove email addresses/);
assert.equal(invalid.prompts.length, 0);
ok("another account cannot answer the prompt, and a rejected post never reaches the person");

// 6. Behind a proxy that holds responses back, no prompt is attempted: the draft comes back at once.
const held = new Client({ name: 'check', version: '1' }, { capabilities: { elicitation: {} } });
let prompted = 0;
held.setRequestHandler(ElicitRequestSchema, async () => { prompted++; return { action: 'accept', content: { publish: true } } as any; });
const heldTransport = new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp`), { requestInit: { headers: { Authorization: `Bearer tok-${alice}`, Via: '1.1 Firebase Hosting' } } });
await held.connect(heldTransport);
assert.equal(heldTransport.sessionId, undefined);
const started = Date.now();
assert.equal(JSON.parse(text(await held.callTool({ name: 'ask_question', arguments: question(7) }))).status, 'draft');
assert.ok(Date.now() - started < 1500 && prompted === 0, 'no prompt and no waiting');
ok('behind a buffering proxy no prompt is attempted; the confirm tool and review link are used');

console.log(results.join('\n'));
process.exit(0);
