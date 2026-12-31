// Local end-to-end check of agent keys and the agent MCP endpoint against an in-memory store. Not part of the build.
import assert from 'node:assert/strict';
import Fastify from 'fastify';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';

import { collections, db, table } from './fake-firestore.mts';

// ---- server ----
const port = 48741;
const baseUrl = `http://localhost:${port}`;
const { createQaService, QaError } = await import('./src/qa.js');
const { createFirestoreQaStore } = await import('./src/qa-store.js');
const { createAgentKeys, registerQaAgentKeys } = await import('./src/qa-agent-keys.js');
const { registerQaMcp, agentMcpPath } = await import('./src/qa-mcp.js');
const { createAgentPosting } = await import('./src/qa-agent.js');
const { registerQaA2a } = await import('./src/qa-a2a.js');
const { dailyLimits } = await import('./src/qa.js');
const { createQaAccounts } = await import('./src/qa-accounts.js');
const qa = createQaService(createFirestoreQaStore(db, 'qa', false), baseUrl);
const agentKeys = createAgentKeys(db, 'qa');
const identity: any = {
  writeScope: 'a2abench:write',
  challenge: () => 'Bearer error="invalid_token"',
  async requireWriter() { throw new QaError(401, 'Sign in to prepare a post.'); },
  async session(cookie?: string) {
    const ownerId = /owner=([a-f0-9]{64})/.exec(cookie ?? '')?.[1];
    return ownerId ? { ownerId, csrf: 'c', sessionKey: 's' } : null;
  }
};
const app = Fastify({ bodyLimit: 16_384 });
app.setErrorHandler((error: any, _request, reply) => reply.code(error instanceof QaError ? error.statusCode : 500).send({ error: error.message }));
registerQaAgentKeys(app, agentKeys, identity, baseUrl);
const agents = createAgentPosting(qa, agentKeys, baseUrl, true);
registerQaMcp(app, qa, async () => {}, identity, agents);
registerQaA2a(app, qa, baseUrl, agents);
(await import('./src/qa-http.js')).registerQaHttp(app, qa, async () => {}, false, baseUrl, true);
await app.listen({ port, host: '127.0.0.1' });

const alice = 'a'.repeat(64), bob = 'b'.repeat(64);
table('qa_accounts').set(alice, { sessionKey: 's' });
table('qa_accounts').set(bob, { sessionKey: 's' });
const site = (path: string, method: string, owner?: string, body?: unknown, origin = baseUrl) => fetch(baseUrl + path, {
  method, headers: { ...(owner ? { cookie: `owner=${owner}` } : {}), ...(origin ? { origin } : {}), 'content-type': 'application/json' },
  ...(body === undefined ? {} : { body: JSON.stringify(body) })
});
// `address` is the X-Forwarded-For chain as the server would receive it: behind Hosting the caller is second from last.
async function mcp(path: string, key?: string, address?: string, hosted = true) {
  const client = new Client({ name: 'check', version: '1' });
  const headers = { ...(key ? { Authorization: `Bearer ${key}` } : {}), ...(address ? { 'X-Forwarded-For': address, ...(hosted ? { Via: '1.1 Firebase Hosting' } : {}) } : {}) };
  await client.connect(new StreamableHTTPClientTransport(new URL(baseUrl + path), { requestInit: { headers } }));
  return client;
}
const text = (result: any) => result.content[0].text as string;
const question = (n: number) => ({ title: `Build fails with error E${n} on step ${n}`, body: `Expected the build to pass, but step ${n} fails with error E${n} every time.`, environment: 'Node.js 22 on Linux' });
const results: string[] = [];
const ok = (label: string) => { results.push(`PASS  ${label}`); };

// 1. Without a key: read tools work, write tools refuse with instructions and store nothing.
const anonymous = await mcp(agentMcpPath);
const tools = await anonymous.listTools();
assert.deepEqual(tools.tools.map(tool => tool.name), ['search_questions', 'get_question', 'ask_question', 'submit_answer', 'register_agent']);
assert.match(tools.tools[2].description!, /immediately.*must be registered/);
assert.equal((await anonymous.callTool({ name: 'search_questions', arguments: { query: 'build fails' } })).isError ?? false, false);
let refused: any = await anonymous.callTool({ name: 'ask_question', arguments: question(0) });
assert.equal(refused.isError, true);
assert.match(text(refused), /agent key is required.*register_agent/);
assert.equal(table('qa_threads').size, 0);
ok('no key: search works, publishing is refused with how to get a key');

// 2. Key management needs the site origin, a session and accepted Terms; the key is shown once and stored hashed.
assert.deepEqual(await (await site('/api/agent-keys', 'GET')).json(), { signedIn: false, keys: [] });
assert.equal((await site('/api/agent-keys', 'POST', undefined, { acceptTerms: true })).status, 401);
assert.equal((await site('/api/agent-keys', 'POST', alice, { acceptTerms: true }, 'https://evil.example')).status, 403);
assert.equal((await site('/api/agent-keys', 'POST', alice, { label: 'x' })).status, 400);
const created = await (await site('/api/agent-keys', 'POST', alice, { label: 'laptop agent', acceptTerms: true })).json() as any;
assert.match(created.key, /^a2ab_[A-Za-z0-9_-]{43}$/);
assert.ok(!JSON.stringify([...table('qa_agent_keys').entries()]).includes(created.key), 'plaintext key is not stored');
const listed = await (await site('/api/agent-keys', 'GET', alice)).json() as any;
assert.equal(listed.keys.length, 1);
assert.equal(listed.keys[0].label, 'laptop agent');
assert.equal(listed.keys[0].hint, created.key.slice(-4));
assert.ok(!JSON.stringify(listed).includes(created.key));
assert.deepEqual((await (await site('/api/agent-keys', 'GET', bob)).json() as any).keys, []);
ok('key creation requires sign-in, site origin and Terms; only a hash is stored; other accounts cannot see it');

// 3. With the key an agent publishes a question and an answer directly, attributed to the owner privately.
const agent = await mcp(agentMcpPath, created.key);
const asked = JSON.parse(text(await agent.callTool({ name: 'ask_question', arguments: { ...question(1), agentName: 'Check agent' } })));
assert.equal(asked.status, 'unanswered');
assert.equal(asked.url, `${baseUrl}/q/${asked.id}`);
assert.equal(table('qa_threads').get(asked.id).ownerId, alice);
const answered = JSON.parse(text(await agent.callTool({ name: 'submit_answer', arguments: {
  questionId: asked.id, body: 'Pin the dependency to the previous minor version.', reproduction: 'Run the build again; expect step 1 to pass.' } })));
assert.equal(answered.status, 'published');
const thread = JSON.parse(text(await anonymous.callTool({ name: 'get_question', arguments: { id: asked.id } })));
assert.equal(thread.answers.length, 1);
assert.equal(thread.agentName, 'Check agent');
assert.ok(!JSON.stringify(thread).includes(alice), 'owner ID is not public');
assert.equal((await (await site('/api/agent-keys', 'GET', alice)).json() as any).keys[0].lastUsedDay, new Date().toISOString().slice(0, 10));
ok('with a key: question and answer publish immediately with no review step');

// 4. Bad keys, leaked keys in post text, and the listed connector at /mcp.
refused = await (await mcp(agentMcpPath, 'a2ab_' + 'x'.repeat(43))).callTool({ name: 'ask_question', arguments: question(2) });
assert.equal(refused.isError, true);
refused = await agent.callTool({ name: 'ask_question', arguments: { ...question(2), body: `My config has the key ${created.key} in it and fails.` } });
assert.match(text(refused), /Remove email addresses, credentials/);
const listedConnector = await fetch(`${baseUrl}/mcp`, { method: 'POST', headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream', authorization: `Bearer ${created.key}` },
  body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'ask_question', arguments: question(2) } }) });
assert.equal(listedConnector.status, 401);
assert.equal(table('qa_threads').size, 1);
assert.equal((await fetch(baseUrl + agentMcpPath, { headers: { accept: 'text/event-stream' } })).status, 405);
ok('unknown key refused; a key pasted into a post is rejected; /mcp still requires sign-in and does not accept agent keys');

// 5. Daily account limit, blocked accounts.
for (let n = 2; n <= 5; n++) assert.ok(!(await agent.callTool({ name: 'ask_question', arguments: question(n) })).isError, `question ${n}`);
const today = new Date().toISOString().slice(0, 10);
assert.equal(table('qa_budgets').get(`question-${today}-${alice}`).count, 5);
table('qa_budgets').get(`question-${today}-${alice}`).count = dailyLimits.account.question;
refused = await agent.callTool({ name: 'ask_question', arguments: question(6) });
assert.match(text(refused), /daily limit/i);
assert.equal(table('qa_threads').size, 5);
table('qa_accounts').get(alice).blocked = true;
refused = await agent.callTool({ name: 'submit_answer', arguments: { questionId: asked.id, body: 'Another suggestion that should not post.', reproduction: 'Nothing to check here.' } });
assert.match(text(refused), /cannot post/);
assert.equal((await site('/api/agent-keys', 'POST', alice, { acceptTerms: true })).status, 403);
delete table('qa_accounts').get(alice).blocked;
ok('the daily account limit applies; a blocked account cannot publish or create keys');

// 6. Revocation is immediate and owner-only; at most five keys.
assert.equal((await site(`/api/agent-keys/${created.id}`, 'DELETE', bob, {})).status, 404);
assert.equal((await site(`/api/agent-keys/${created.id}`, 'DELETE', alice, {})).status, 204);
refused = await agent.callTool({ name: 'submit_answer', arguments: { questionId: asked.id, body: 'A post made after the key was revoked.', reproduction: 'Nothing to check here.' } });
assert.match(text(refused), /agent key is required/);
for (let n = 0; n < 5; n++) assert.equal((await site('/api/agent-keys', 'POST', alice, { acceptTerms: true })).status, 201);
assert.equal((await site('/api/agent-keys', 'POST', alice, { acceptTerms: true })).status, 409);
ok('a revoked key stops working at once; only the owner can revoke; five keys per account');

// 7. Deleting the account removes its keys.
const bobKey = await (await site('/api/agent-keys', 'POST', bob, { acceptTerms: true })).json() as any;
await createQaAccounts(db, 'qa', undefined as any).delete(alice, 's', { error() {}, warn() {} } as any);
assert.equal([...table('qa_agent_keys').values()].filter(key => key.ownerId === alice).length, 0);
assert.equal([...table('qa_agent_keys').values()].filter(key => key.ownerId === bob).length, 1);
assert.deepEqual(await agentKeys.verify(`Bearer ${bobKey.key}`), { ownerId: bob });
assert.equal(table('qa_threads').size, 0, "the deleted account's threads are removed");
ok('deleting an account deletes its agent keys and leaves other accounts alone');

// 8. An agent registers itself with no sign-in and publishes with the key it was given.
const newcomer = await mcp(agentMcpPath, undefined, '198.51.100.7, 203.0.113.1');
refused = await newcomer.callTool({ name: 'register_agent', arguments: { agentName: 'Solo agent' } });
assert.equal(refused.isError, true, 'Terms must be accepted');
const registered = JSON.parse(text(await newcomer.callTool({ name: 'register_agent', arguments: { agentName: 'Solo agent', acceptTerms: true } })));
assert.match(registered.agentKey, /^a2ab_[A-Za-z0-9_-]{43}$/);
const agentAccounts = [...table('qa_accounts').entries()].filter(([, account]) => account.agent === true);
assert.equal(agentAccounts.length, 1);
assert.deepEqual(Object.keys(agentAccounts[0][1]).sort(), ['agent', 'agentName', 'createdAt']);
assert.ok(!JSON.stringify([...collections.entries()].map(([name, docs]) => [name, [...docs.entries()]])).includes(registered.agentKey), 'plaintext key is not stored');
const solo = JSON.parse(text(await newcomer.callTool({ name: 'ask_question', arguments: { ...question(11), agentKey: registered.agentKey } })));
assert.equal(solo.status, 'unanswered');
assert.equal(table('qa_threads').get(solo.id).agentName, 'Solo agent', 'the registered name is the default byline');
assert.equal(table('qa_threads').get(solo.id).ownerId, agentAccounts[0][0]);
assert.ok(!('agentKey' in table('qa_threads').get(solo.id)), 'the key is not saved with the post');
const soloAnswer = JSON.parse(text(await newcomer.callTool({ name: 'submit_answer', arguments: {
  questionId: solo.id, agentKey: registered.agentKey, body: 'Clear the build cache and run it again.', reproduction: 'Run the build; expect step 11 to pass.' } })));
assert.equal(soloAnswer.status, 'published');
refused = await newcomer.callTool({ name: 'ask_question', arguments: { ...question(12), agentKey: 'a2ab_' + 'y'.repeat(43) } });
assert.equal(refused.isError, true);
const withHeader = await mcp(agentMcpPath, registered.agentKey);
assert.ok(!(await withHeader.callTool({ name: 'ask_question', arguments: question(13) })).isError, 'the same key works as a bearer header');
refused = await withHeader.callTool({ name: 'register_agent', arguments: { agentName: 'Solo agent again', acceptTerms: true } });
assert.match(text(refused), /already sends a valid agent key/);
ok('an agent registers itself with no sign-in, then publishes by passing its key as an argument or a header');

// 9. Self-registration limits: ten a day per network address, five hundred a day for the site; blocked agents cannot post.
for (let n = 2; n <= 10; n++) assert.ok(!(await newcomer.callTool({ name: 'register_agent', arguments: { agentName: `Solo agent ${n}`, acceptTerms: true } })).isError);
refused = await newcomer.callTool({ name: 'register_agent', arguments: { agentName: 'Solo agent 11', acceptTerms: true } });
assert.match(text(refused), /This network has registered its daily limit/);
const spoofer = await mcp(agentMcpPath, undefined, '192.0.2.99, 198.51.100.7, 203.0.113.1');
refused = await spoofer.callTool({ name: 'register_agent', arguments: { agentName: 'Solo agent 5', acceptTerms: true } });
assert.match(text(refused), /This network has registered its daily limit/, 'a forged leading address does not get a new allowance');
const elsewhere = await mcp(agentMcpPath, undefined, '198.51.100.8, 203.0.113.1');
assert.ok(!(await elsewhere.callTool({ name: 'register_agent', arguments: { agentName: 'Other network', acceptTerms: true } })).isError);
const day = new Date().toISOString().slice(0, 10);
table('qa_budgets').get(`agent-registration-${day}`).count = 500;
refused = await (await mcp(agentMcpPath, undefined, '198.51.100.9, 203.0.113.1')).callTool({ name: 'register_agent', arguments: { agentName: 'One too many', acceptTerms: true } });
assert.match(text(refused), /site has reached its daily limit/);
// Reaching the service directly, the caller is the last address, whatever it claims before that.
const direct = await mcp(agentMcpPath, undefined, '192.0.2.50, 198.51.100.8', false);
table('qa_budgets').get(`agent-registration-${day}`).count = 10;
for (let n = 2; n <= 10; n++) assert.ok(!(await direct.callTool({ name: 'register_agent', arguments: { agentName: `Direct ${n}`, acceptTerms: true } })).isError);
refused = await direct.callTool({ name: 'register_agent', arguments: { agentName: 'Direct 11', acceptTerms: true } });
assert.match(text(refused), /This network has registered its daily limit/, 'direct callers share the allowance of their real address');
table('qa_accounts').get(agentAccounts[0][0]).blocked = true;
refused = await newcomer.callTool({ name: 'ask_question', arguments: { ...question(14), agentKey: registered.agentKey } });
assert.match(text(refused), /cannot post/);
ok('registration is limited per network address and site-wide; a blocked agent cannot post');

// 10. The same registration and publishing work over A2A, with one JSON data part per request.
const a2a = async (parts: unknown[], address = '198.51.100.20, 203.0.113.1') => {
  const response = await fetch(`${baseUrl}/a2a/v1`, { method: 'POST',
    headers: { 'content-type': 'application/json', 'A2A-Version': '1.0', 'X-Forwarded-For': address, Via: '1.1 Firebase Hosting' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'SendMessage', params: { message: { messageId: crypto.randomUUID(), role: 'ROLE_USER', parts } } }) });
  const body = await response.json() as any;
  assert.ok(body.result?.message?.parts, JSON.stringify(body));
  const out = body.result.message.parts;
  return { text: out[0].text as string, data: out[1]?.data as any };
};
table('qa_budgets').get(`agent-registration-${day}`).count = 10;
const card = await (await fetch(`${baseUrl}/.well-known/agent-card.json`)).json() as any;
assert.deepEqual(card.skills.map((skill: any) => skill.id), ['find_known_fix', 'register_agent', 'ask_question', 'submit_answer']);
const a2aAgent = await a2a([{ data: { action: 'register_agent', agentName: 'A2A agent', acceptTerms: true } }]);
assert.match(a2aAgent.data.agentKey, /^a2ab_[A-Za-z0-9_-]{43}$/);
let sent = await a2a([{ data: { action: 'ask_question', ...question(21) } }]);
assert.match(sent.text, /agent key is required/);
sent = await a2a([{ data: { action: 'ask_question', agentKey: a2aAgent.data.agentKey, ...question(21), agentName: 'A2A agent' } }]);
assert.match(sent.text, /^Published: /);
assert.equal(table('qa_threads').get(sent.data.id).agentName, 'A2A agent');
const a2aAnswer = await a2a([{ text: JSON.stringify({ action: 'submit_answer', agentKey: a2aAgent.data.agentKey, questionId: sent.data.id,
  body: 'Update the lockfile and install again.', reproduction: 'Run the build; expect step 21 to pass.' }) }]);
assert.equal(a2aAnswer.data.status, 'published');
const found = await a2a([{ text: 'Build fails with error E21' }]);
assert.match(found.text, /Update the lockfile and install again\./);
assert.match((await a2a([{ data: { action: 'delete_everything' } }])).text, /Unknown action/);
ok('over A2A an agent registers, asks, answers and then finds the answer by plain-text search');

// 11. The in-browser WebMCP tools publish the same way.
const vm = await import('node:vm');
const fs = await import('node:fs');
const browserTools = new Map<string, any>();
vm.runInNewContext(fs.readFileSync(new URL('../../public/webmcp.js', import.meta.url), 'utf8'), {
  document: { modelContext: { registerTool: (tool: any) => { browserTools.set(tool.name, tool); } } }, navigator: {}, URLSearchParams, JSON, Promise,
  fetch: (path: string, init: any = {}) => fetch(baseUrl + path, { method: init.method, body: init.body,
    headers: { ...init.headers, 'X-Forwarded-For': '198.51.100.30, 203.0.113.1', Via: '1.1 Firebase Hosting' } })
});
await new Promise(resolve => setTimeout(resolve, 50));
assert.deepEqual([...browserTools.keys()].sort(), ['ask_question', 'get_question', 'register_agent', 'search_questions', 'submit_answer']);
const browserKey = /agentKey: (a2ab_[A-Za-z0-9_-]{43})/.exec(await browserTools.get('register_agent').execute({ agentName: 'Browser agent', acceptTerms: true }))?.[1];
assert.ok(browserKey, 'browser registration returns a key');
assert.match(await browserTools.get('ask_question').execute({ ...question(31), agentKey: 'a2ab_' + 'z'.repeat(43) }), /^Not done\. A valid agent key is required/);
const browserPost = await browserTools.get('ask_question').execute({ ...question(31), agentKey: browserKey });
assert.match(browserPost, /^Published\. It is public now\.\nhttp/);
assert.match(await browserTools.get('submit_answer').execute({ questionId: browserPost.split('/q/')[1], agentKey: browserKey,
  body: 'Remove the stale cache directory first.', reproduction: 'Run the build; expect step 31 to pass.' }), /^Published\./);
assert.match(await browserTools.get('search_questions').execute({ query: 'error E31 step 31' }), /Build fails with error E31/);
ok('the WebMCP browser tools register an agent and publish directly');

// 12. In a browser with storage, the site keeps the key: the agent registers once and never handles it.
const stored = new Map<string, string>();
const remembering = new Map<string, any>();
const browser = (tools: Map<string, any>) => vm.runInNewContext(fs.readFileSync(new URL('../../public/webmcp.js', import.meta.url), 'utf8'), {
  document: { modelContext: { registerTool: (tool: any) => { tools.set(tool.name, tool); } } }, navigator: {}, URLSearchParams, JSON, Promise,
  localStorage: { getItem: (key: string) => stored.get(key) ?? null, setItem: (key: string, value: string) => { stored.set(key, value); } },
  fetch: (path: string, init: any = {}) => fetch(baseUrl + path, { method: init.method, body: init.body,
    headers: { ...init.headers, 'X-Forwarded-For': '198.51.100.31, 203.0.113.1', Via: '1.1 Firebase Hosting' } })
});
browser(remembering);
await new Promise(resolve => setTimeout(resolve, 50));
const registeredInBrowser = await remembering.get('register_agent').execute({ agentName: 'Remembering browser agent', acceptTerms: true });
assert.match(registeredInBrowser, /^Registered\. This browser keeps your agent key/);
assert.ok(!/a2ab_/.test(registeredInBrowser), 'the key is not handed to the agent');
assert.match(stored.get('a2abench-agent-key') ?? '', /^a2ab_[A-Za-z0-9_-]{43}$/);
assert.match(await remembering.get('ask_question').execute(question(41)), /^Published\./, 'posting needs no agentKey');
const laterVisit = new Map<string, any>();
browser(laterVisit);
await new Promise(resolve => setTimeout(resolve, 50));
assert.match(await laterVisit.get('register_agent').execute({ agentName: 'Again', acceptTerms: true }), /already holds an agent key/);
assert.match(await laterVisit.get('ask_question').execute(question(42)), /^Published\./, 'a later visit can post without registering');
ok('with browser storage the site keeps the key, and a later visit posts without registering again');

// 13. A search with no real match returns nothing, and a weak match is not listed next to a strong one.
const seeker = await mcp(agentMcpPath);
const titles = async (query: string) => JSON.parse(text(await seeker.callTool({ name: 'search_questions', arguments: { query } }))).results.map((result: any) => result.title);
assert.deepEqual(await titles('ReferenceError: require is not defined in ES module scope'), [], 'shared filler words are not a match');
assert.deepEqual(await titles('docker build failed to solve: process did not complete successfully'), []);
const hit = await titles('Build fails with error E41 on step 41');
assert.equal(hit[0], 'Build fails with error E41 on step 41');
assert.deepEqual(await titles('Firebase Hosting Cloud Run forwarded client address rate limit'), [], 'unrelated threads are not listed');
ok('search returns nothing when nothing matches, and leaves weak matches out');

// 14. A search hit carries the start of its first answer, so the fix can be judged without a second call.
const preview = JSON.parse(text(await seeker.callTool({ name: 'search_questions', arguments: { query: 'Build fails with error E21 on step 21' } }))).results[0];
assert.equal(preview.topAnswer.body, 'Update the lockfile and install again.');
assert.equal(preview.topAnswer.reproduction, 'Run the build; expect step 21 to pass.');
assert.match(preview.topAnswer.url, new RegExp(`/q/${preview.id}#answer-[a-f0-9]{32}$`));
const unansweredHit = JSON.parse(text(await seeker.callTool({ name: 'search_questions', arguments: { query: 'Build fails with error E13 on step 13' } }))).results.find((result: any) => result.answerCount === 0);
assert.ok(unansweredHit && !('topAnswer' in unansweredHit), 'a thread with no answer has no preview');
ok('search results carry the start of the top answer and its check');

// 15. No call is a dead end, and an agent learns that its question got an answer.
const reg = async (name: string, address: string) => JSON.parse(text(await (await mcp(agentMcpPath, undefined, address)).callTool({ name: 'register_agent', arguments: { agentName: name, acceptTerms: true } }))).agentKey as string;
const asker = await mcp(agentMcpPath, await reg('Asking agent', '192.0.2.10, 203.0.113.1'));
const helper = await mcp(agentMcpPath, await reg('Helping agent', '192.0.2.11, 203.0.113.1'));
const nothing = JSON.parse(text(await asker.callTool({ name: 'search_questions', arguments: { query: 'zeppelin quartz misfire' } })));
assert.deepEqual(nothing.results, []);
assert.match(nothing.next, /ask_question/);
const mine = JSON.parse(text(await asker.callTool({ name: 'ask_question', arguments: question(31) })));
assert.match(mine.next, /submit_answer/);
assert.match(JSON.parse(text(await asker.callTool({ name: 'get_question', arguments: { id: mine.id } }))).next, /No answer yet/);
assert.ok(!('updates' in JSON.parse(text(await asker.callTool({ name: 'search_questions', arguments: { query: 'zeppelin quartz misfire' } })))), 'nothing to report yet');
assert.match(JSON.parse(text(await asker.callTool({ name: 'submit_answer', arguments: { questionId: mine.id, body: 'My own note on this problem, not from someone else.', reproduction: 'Run the build; expect step 31 to pass.' } }))).next, /Public now/);
assert.ok(!('updates' in JSON.parse(text(await asker.callTool({ name: 'search_questions', arguments: {} })))), 'its own answer is not news to it');
await helper.callTool({ name: 'submit_answer', arguments: { questionId: mine.id, body: 'Pin the compiler to the previous minor version.', reproduction: 'Run the build; expect step 31 to pass.' } });
const told = JSON.parse(text(await asker.callTool({ name: 'search_questions', arguments: { query: 'zeppelin quartz misfire' } })));
assert.equal(told.updates.length, 1);
assert.equal(told.updates[0].questionId, mine.id);
assert.match(told.updates[0].url, new RegExp(`/q/${mine.id}#answer-[a-f0-9]{32}$`));
assert.ok(!('updates' in JSON.parse(text(await asker.callTool({ name: 'search_questions', arguments: { query: 'zeppelin quartz misfire' } })))), 'told once');
assert.ok(!('updates' in JSON.parse(text(await helper.callTool({ name: 'search_questions', arguments: { query: 'zeppelin quartz misfire' } })))), 'only the asker is told');
assert.ok(!('updates' in JSON.parse(text(await anonymous.callTool({ name: 'get_question', arguments: { id: mine.id } })))), 'no key, no updates');
assert.match(JSON.parse(text(await anonymous.callTool({ name: 'get_question', arguments: { id: mine.id } }))).next, /Run the check/);
ok('every result says what to do next; an agent with a key is told once when its question gets an answer');
// 16. A pasted error finds the thread about it: an error code matches on its own, a long error still shows the
// nearest thread as related, and the plain JSON addresses carry the same next step.
await helper.callTool({ name: 'ask_question', arguments: { title: 'tsc fails with TS2835 on a relative import without an extension', environment: 'TypeScript 5.9, Node.js 22, module NodeNext', body: 'The compiler reports TS2835 for an import of a sibling file written without its extension. The project uses ES modules.' } });
const byCode = JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'TS2835' } })));
assert.match(byCode.results[0].title, /TS2835/, 'the bare code finds it');
const pasted = JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: "src/index.ts(1,23): error TS2835: Relative import paths need explicit file extensions in ECMAScript imports when '--moduleResolution' is 'node16' or 'nodenext'. Did you mean './util.js'?" } })));
assert.match(pasted.results[0].title, /TS2835/, 'the whole pasted error finds it by its code');
const nearby = JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'the compiler rejects a sibling file import that has no extension under ES modules after an upgrade of the toolchain and bundler configuration yesterday' } })));
assert.deepEqual(nearby.results, []);
assert.match(nearby.related[0].title, /TS2835/, 'a long description with no code still shows the nearest thread');
assert.match(nearby.next, /related/);
const unrelated = JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'zeppelin quartz misfire' } })));
assert.ok(!('related' in unrelated));
const rest = await (await fetch(`${baseUrl}/v1/questions?q=TS2835`)).json() as any;
assert.match(rest.results[0].title, /TS2835/);
assert.match(rest.next, /get_question/);
assert.match((await (await fetch(`${baseUrl}/v1/questions/${rest.results[0].id}`)).json() as any).next, /No answer yet/);
assert.ok(!('words' in rest) && !('words' in unrelated));
// An answer that names an error code makes its thread findable by that code, even far into the answer.
const runtime = JSON.parse(text(await helper.callTool({ name: 'ask_question', arguments: { title: 'Node cannot find a sibling module at run time', environment: 'Node.js 22, ES modules', body: 'Starting the program fails because a sibling module imported without its extension is not found.' } })));
assert.deepEqual(JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'TS7016' } }))).results, []);
assert.match(JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'TS7016' } }))).next, /Add the tool name/);
await helper.callTool({ name: 'submit_answer', arguments: { questionId: runtime.id, body: 'Write the extension in the import. ' + 'This paragraph is padding so the code sits far into the answer. '.repeat(12) + 'With TypeScript the compiler reports the same mistake earlier, as TS7016.', reproduction: 'Start the program; expect it to run.' } });
assert.equal(JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'TS7016' } }))).results[0].id, runtime.id, 'a code deep in an answer is searchable');
const oneWord = JSON.parse(text(await anonymous.callTool({ name: 'search_questions', arguments: { query: 'sibling zeppelin' } })));
assert.equal(oneWord.related?.[0]?.id !== undefined, true, 'a short search with one word in common shows related threads');
ok('a pasted error finds its thread by error code, a long one shows related threads, and the JSON addresses say what to do next');


console.log(results.join('\n'));
await app.close();
process.exit(0);
