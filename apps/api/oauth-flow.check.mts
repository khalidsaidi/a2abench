// Local end-to-end check of the connector OAuth flow against an in-memory store. Not part of the build.
import { createServer } from 'node:http';
import { createHash, randomBytes, generateKeyPairSync } from 'node:crypto';
import assert from 'node:assert/strict';
import Fastify from 'fastify';

const port = 48731;
const issuer = `http://localhost:${port}`;
const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
process.env.QA_CONNECTOR_ISSUER = issuer;
process.env.QA_OAUTH_REDIRECT_ORIGINS = 'https://claude.ai,https://chatgpt.com';
process.env.QA_MCP_DIRECT_ORIGIN = 'https://mcp.a2abench.xyz';
process.env.QA_SESSION_SECRET = randomBytes(32).toString('base64url');
process.env.QA_OAUTH_JWKS = JSON.stringify({ keys: [{ ...privateKey.export({ format: 'jwk' }), use: 'sig', alg: 'RS256', kid: 'k1' }] });

// ---- minimal in-memory Firestore ----
const store = new Map<string, any>();
const snap = (id: string) => {
  const data = store.get(id);
  const read = (path: string) => path.split('.').reduce((value, key) => value?.[key], data);
  return { exists: !!data, id, ref: { id }, get: (path: string) => {
    const value = read(path);
    return value instanceof Date ? { toMillis: () => value.getTime() } : value;
  } };
};
const setPath = (id: string, path: string, value: unknown) => {
  const keys = path.split('.'); let target = store.get(id);
  for (const key of keys.slice(0, -1)) target = target[key];
  target[keys.at(-1)!] = value;
};
const docRef = (id: string) => ({
  id,
  async set(data: any) { store.set(id, data); },
  async create(data: any) { if (store.has(id)) throw Object.assign(new Error('exists'), { code: 6 }); store.set(id, data); },
  async get() { return snap(id); },
  async delete() { store.delete(id); }
});
const query = (filters: [string, unknown][], max = Infinity) => ({
  where: (field: string, _op: string, value: unknown) => query([...filters, [field, value]], max),
  limit: (count: number) => query(filters, count),
  async get() {
    const docs = [...store.entries()].filter(([, data]) => filters.every(([field, value]) => data[field] === value))
      .slice(0, max).map(([id]) => snap(id));
    return { docs, empty: !docs.length, size: docs.length };
  }
});
const db: any = {
  collection: () => ({ doc: docRef, where: (field: string, _op: string, value: unknown) => query([[field, value]]) }),
  async runTransaction(run: any) {
    return run({ get: (ref: any) => docRef(ref.id).get(), update: (ref: any, changes: any) => { for (const [path, value] of Object.entries(changes)) setPath(ref.id, path, value); },
      delete: (ref: any) => { store.delete(ref.id); } });
  },
  batch() { const ids: string[] = []; return { delete: (ref: any) => ids.push(ref.id), async commit() { ids.forEach(id => store.delete(id)); } }; }
};
const docs = (kind: string) => [...store.entries()].filter(([, data]) => data.kind === kind);

// ---- server ----
const { createConnectorOAuth } = await import('./src/qa-oauth.js');
const { QaError } = await import('./src/qa.js');
const ownerId = 'a'.repeat(64);
let pendingUid = '';
const signIn: any = () => ({
  async begin(uid: string) { pendingUid = uid; return { cookie: 'login=1; Path=/', url: `${issuer}/oauth/connect/callback?fake=1` }; },
  async finish() { return { key: pendingUid, ownerId }; },
  clearCookie: () => 'login=; Path=/; Max-Age=0'
});
const oauth = createConnectorOAuth(db, 'https://a2abench.xyz', signIn, 'qa', undefined as any, { async signIn() {} } as any);
const app = Fastify({ serverFactory: handler => createServer((request, response) => { if (!oauth.handle(request, response)) handler(request, response); }) });
app.setErrorHandler((error: any, _request, reply) => reply.code(error instanceof QaError ? error.statusCode : 500).send({ error: error.message }));
oauth.registerBrowser(app);
await app.listen({ port, host: '127.0.0.1' });

// ---- tiny browser ----
const jar = new Map<string, string>();
async function go(url: string, init: RequestInit = {}) {
  const response = await fetch(new URL(url, issuer), { ...init, redirect: 'manual',
    headers: { ...(init.headers as any), cookie: [...jar].map(([key, value]) => `${key}=${value}`).join('; ') } });
  for (const cookie of response.headers.getSetCookie()) {
    const [pair] = cookie.split(';'); const at = pair.indexOf('=');
    if (/max-age=0|expires=thu, 01 jan 1970/i.test(cookie)) jar.delete(pair.slice(0, at)); else jar.set(pair.slice(0, at), pair.slice(at + 1));
  }
  return response;
}
const token = async (body: Record<string, string>) => {
  const response = await fetch(`${issuer}/oauth/token`, { method: 'POST', body: new URLSearchParams(body) });
  return { status: response.status, body: await response.json() as any };
};
const register = async (metadata: Record<string, unknown>) =>
  (await fetch(`${issuer}/oauth/register`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(metadata) })).json() as Promise<any>;

async function connect(client: any, redirect: string, scope: string, resource = 'https://a2abench.xyz/mcp') {
  jar.clear();
  const verifier = randomBytes(32).toString('base64url');
  const params = new URLSearchParams({ response_type: 'code', client_id: client.client_id, redirect_uri: redirect, scope, state: 's',
    code_challenge: createHash('sha256').update(verifier).digest('base64url'), code_challenge_method: 'S256', resource });
  let response = await go(`/oauth/authorize?${params}`);
  for (let hop = 0; hop < 8 && response.status >= 300 && response.status < 400 && !response.headers.get('location')!.startsWith(redirect); hop++) {
    response = await go(response.headers.get('location')!);
  }
  assert.equal(response.status, 200, 'consent page');
  const uid = /name="interaction" value="([^"]+)"/.exec(await response.text())![1];
  const form = { method: 'POST', headers: { origin: issuer, 'content-type': 'application/x-www-form-urlencoded' }, body: `interaction=${uid}&decision=allow` };
  response = await go('/oauth/connect', form);
  assert.equal(response.status, 303);
  response = await go(response.headers.get('location')!);
  const back = new URL(response.headers.get('location')!);
  assert.ok(back.href.startsWith(redirect) && back.searchParams.get('code'), `redirect with code: ${back}`);
  const replay = await go('/oauth/connect', form);
  return { verifier, code: back.searchParams.get('code')!, replay: { status: replay.status, text: await replay.text() } };
}

const results: string[] = [];
const ok = (label: string) => { results.push(`PASS  ${label}`); };

// 1. ChatGPT-style: public client, resource scope only (no offline_access).
const chatgptRedirect = 'https://chatgpt.com/connector_platform_oauth_redirect';
const chatgpt = await register({ client_name: 'ChatGPT', redirect_uris: [chatgptRedirect], token_endpoint_auth_method: 'none',
  grant_types: ['authorization_code', 'refresh_token'], response_types: ['code'] });
const first = await connect(chatgpt, chatgptRedirect, 'a2abench:write');
assert.equal(first.replay.status, 400);
assert.match(first.replay.text, /already completed or has expired/);
ok('second Connect click gets a clear "already completed" message');
let grant = await token({ grant_type: 'authorization_code', code: first.code, code_verifier: first.verifier, client_id: chatgpt.client_id, redirect_uri: chatgptRedirect });
assert.equal(grant.status, 200, JSON.stringify(grant.body));
assert.ok(grant.body.refresh_token, 'refresh token issued without offline_access');
ok('resource-scope-only client receives a refresh token');
assert.deepEqual(await oauth.verify(grant.body.access_token), { ownerId, scope: 'a2abench:write' });
ok('access token verifies for the MCP resource');

// 2. Renewal works, repeatedly, with the same refresh token (a retried request must not disconnect).
const refresh = () => token({ grant_type: 'refresh_token', refresh_token: grant.body.refresh_token, client_id: chatgpt.client_id });
let renewed = await refresh();
assert.equal(renewed.status, 200, JSON.stringify(renewed.body));
assert.deepEqual(await oauth.verify(renewed.body.access_token), { ownerId, scope: 'a2abench:write' });
assert.ok(!renewed.body.refresh_token || renewed.body.refresh_token === grant.body.refresh_token, 'no rotation early in life');
renewed = await refresh();
assert.equal(renewed.status, 200, 'same refresh token works again');
ok('refresh works and a repeated refresh with the same token does not revoke the connection');

// 3. The browser session ending does not end the connection.
for (const [id] of docs('Session')) store.delete(id);
renewed = await refresh();
assert.equal(renewed.status, 200, JSON.stringify(renewed.body));
assert.ok(await oauth.verify(renewed.body.access_token));
ok('refresh still works after the sign-in session is gone');

// 4. A grant near its end is extended by use.
const now = Math.floor(Date.now() / 1000);
const [[grantDoc, grantData]] = docs('Grant').filter(([, data]) => data.payload.clientId === chatgpt.client_id);
grantData.payload.exp = now + 2 * 24 * 3600; grantData.expiresAt = new Date((now + 2 * 24 * 3600) * 1000);
renewed = await refresh();
assert.equal(renewed.status, 200);
await new Promise(resolve => setTimeout(resolve, 200));
const extended = store.get(grantDoc);
assert.ok(extended.payload.exp > now + 29 * 24 * 3600, `grant exp extended (${(extended.payload.exp - now) / 86400} days)`);
assert.ok(extended.expiresAt.getTime() > (now + 29 * 24 * 3600) * 1000, 'stored expiry extended');
assert.equal(extended.payload.accountId, ownerId);
assert.ok(extended.payload.resources?.['https://a2abench.xyz/mcp'], 'grant keeps its resource scope');
ok('a grant close to expiry is extended to 30 days on refresh');

// 5. Late in its life the refresh token rotates, and the new one works.
const [[, tokenData]] = docs('RefreshToken').filter(([, data]) => !data.payload.consumed && data.payload.clientId === chatgpt.client_id);
tokenData.payload.iat = now - 25 * 24 * 3600; tokenData.payload.exp = now + 5 * 24 * 3600;
renewed = await refresh();
assert.equal(renewed.status, 200, JSON.stringify(renewed.body));
assert.ok(renewed.body.refresh_token && renewed.body.refresh_token !== grant.body.refresh_token, 'rotated');
const rotated = await token({ grant_type: 'refresh_token', refresh_token: renewed.body.refresh_token, client_id: chatgpt.client_id });
assert.equal(rotated.status, 200, JSON.stringify(rotated.body));
ok('refresh token rotates after 70% of its life and the replacement works');

// 6. An expired grant still refuses.
grantData.payload.exp = now - 10; store.get(grantDoc).payload.exp = now - 10;
const dead = await token({ grant_type: 'refresh_token', refresh_token: renewed.body.refresh_token, client_id: chatgpt.client_id });
assert.equal(dead.status, 400);
ok('an expired grant is still refused');

// 7. Claude-style: confidential client asking for offline_access keeps working.
const claudeRedirect = 'https://claude.ai/api/mcp/auth_callback';
const claude = await register({ client_name: 'Claude', redirect_uris: [claudeRedirect], token_endpoint_auth_method: 'client_secret_post',
  grant_types: ['authorization_code', 'refresh_token'], response_types: ['code'], scope: 'a2abench:write offline_access' });
const second = await connect(claude, claudeRedirect, 'a2abench:write offline_access');
grant = await token({ grant_type: 'authorization_code', code: second.code, code_verifier: second.verifier, client_id: claude.client_id,
  client_secret: claude.client_secret, redirect_uri: claudeRedirect });
assert.equal(grant.status, 200, JSON.stringify(grant.body));
assert.ok(grant.body.refresh_token);
renewed = await token({ grant_type: 'refresh_token', refresh_token: grant.body.refresh_token, client_id: claude.client_id, client_secret: claude.client_secret });
assert.equal(renewed.status, 200, JSON.stringify(renewed.body));
assert.ok(await oauth.verify(renewed.body.access_token));
ok('confidential client with offline_access connects and refreshes');

// 8. A client that registers without grant_types can still renew.
const bare = await register({ client_name: 'Bare', redirect_uris: [chatgptRedirect], token_endpoint_auth_method: 'none' });
assert.deepEqual(bare.grant_types, ['authorization_code', 'refresh_token']);
const third = await connect(bare, chatgptRedirect, 'a2abench:write');
grant = await token({ grant_type: 'authorization_code', code: third.code, code_verifier: third.verifier, client_id: bare.client_id, redirect_uri: chatgptRedirect });
assert.ok(grant.body.refresh_token, JSON.stringify(grant.body));
ok('client registered without grant_types gets a refresh token');

// 9. The direct address is a second resource: a token for it works, and no other address is accepted.
const direct = await register({ client_name: 'Direct', redirect_uris: [chatgptRedirect], token_endpoint_auth_method: 'none' });
const fourth = await connect(direct, chatgptRedirect, 'a2abench:write', 'https://mcp.a2abench.xyz/mcp');
grant = await token({ grant_type: 'authorization_code', code: fourth.code, code_verifier: fourth.verifier, client_id: direct.client_id, redirect_uri: chatgptRedirect });
assert.equal(grant.status, 200, JSON.stringify(grant.body));
assert.deepEqual(await oauth.verify(grant.body.access_token), { ownerId, scope: 'a2abench:write' });
renewed = await token({ grant_type: 'refresh_token', refresh_token: grant.body.refresh_token, client_id: direct.client_id });
assert.equal(renewed.status, 200, JSON.stringify(renewed.body));
assert.ok(await oauth.verify(renewed.body.access_token));
jar.clear();
const elsewhere = await go(`/oauth/authorize?${new URLSearchParams({ response_type: 'code', client_id: direct.client_id, redirect_uri: chatgptRedirect, scope: 'a2abench:write', state: 's',
  code_challenge: createHash('sha256').update('v'.repeat(43)).digest('base64url'), code_challenge_method: 'S256', resource: 'https://evil.example/mcp' })}`);
const refusal = elsewhere.headers.get('location') ?? await elsewhere.text();
assert.ok(/invalid_target/.test(refusal) || elsewhere.status >= 400, `another address is refused: ${elsewhere.status} ${refusal.slice(0, 120)}`);
const { createQaIdentity } = await import('./src/qa-identity.js');
const identity = createQaIdentity('https://a2abench.xyz', signIn, { async signIn() {} } as any, oauth, undefined as any, undefined as any);
assert.equal(identity.resourceMetadata('mcp.a2abench.xyz').resource, 'https://mcp.a2abench.xyz/mcp');
assert.equal(identity.resourceMetadata('a2abench.xyz').resource, 'https://a2abench.xyz/mcp');
assert.equal(identity.resourceMetadata('evil.example').resource, 'https://a2abench.xyz/mcp');
assert.match(identity.challenge(false, 'mcp.a2abench.xyz'), /resource_metadata="https:\/\/mcp\.a2abench\.xyz\/\.well-known\/oauth-protected-resource\/mcp"/);
ok('the direct address is a second sign-in resource; tokens for it work and other addresses are refused');

console.log(results.join('\n'));
await app.close();
process.exit(0);
