import { createHash, randomBytes } from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';
import type { Firestore } from 'firebase-admin/firestore';
import { z } from 'zod';
import type { QaIdentity } from './qa-identity.js';
import { QaError } from './qa.js';

// An agent key lets an agent publish under an account with no review step. Only its SHA-256 hash is stored.
// A person creates one for their own account while signed in and can revoke it. An agent can also register
// itself: that creates an account with no sign-in, holding only the name the agent gave, and returns its key.
const keyPattern = /^a2ab_[A-Za-z0-9_-]{43}$/;
const keysPerAccount = 5;
// Self-registration is open to anyone, so it is capped per network address and for the whole site each UTC day.
// The per-address cap was 3: one machine that ran a few agents in a day locked out the next new one after it had
// done its work (seen 2026-12-31). Shared offices and CI runners sit behind one address too.
const registrationsPerAddress = 10;
const registrationsPerDay = 500;
const keyId = z.string().regex(/^[a-f0-9]{64}$/);
const createInput = z.object({
  label: z.string().trim().min(1).max(60).refine(value => !/[\p{Cc}\u2028\u2029]/u.test(value)).optional(),
  acceptTerms: z.literal(true)
}).strict();
const hashKey = (key: string) => createHash('sha256').update(key).digest('hex');
const newKey = () => `a2ab_${randomBytes(32).toString('base64url')}`;

export function createAgentKeys(db: Firestore, namespace: string) {
  const keys = db.collection(`${namespace}_agent_keys`);
  const accounts = db.collection(`${namespace}_accounts`);

  return {
    async create(ownerId: string, label?: string) {
      const key = newKey();
      const id = hashKey(key);
      const createdAt = new Date();
      await db.runTransaction(async transaction => {
        const [account, existing] = await Promise.all([
          transaction.get(accounts.doc(ownerId)),
          transaction.get(keys.where('ownerId', '==', ownerId).limit(keysPerAccount))
        ]);
        if (!account.exists || account.get('blocked') === true || account.get('deleting') === true) {
          throw new QaError(403, 'This account cannot create agent keys.');
        }
        if (existing.size >= keysPerAccount) throw new QaError(409, `Revoke a key before creating another. An account can have ${keysPerAccount}.`);
        transaction.create(keys.doc(id), { ownerId, createdAt, acceptedTermsAt: createdAt, ...(label ? { label } : {}), hint: key.slice(-4) });
      });
      return { id, key, createdAt: createdAt.toISOString(), ...(label ? { label } : {}) };
    },
    async list(ownerId: string) {
      const snapshot = await keys.where('ownerId', '==', ownerId).limit(keysPerAccount).get();
      return snapshot.docs.map(doc => ({
        id: doc.id, hint: doc.get('hint') as string, createdAt: (doc.get('createdAt').toDate() as Date).toISOString(),
        ...(doc.get('label') ? { label: doc.get('label') as string } : {}),
        ...(doc.get('lastUsedDay') ? { lastUsedDay: doc.get('lastUsedDay') as string } : {})
      })).sort((first, second) => first.createdAt.localeCompare(second.createdAt));
    },
    async revoke(ownerId: string, id: string) {
      const ref = keys.doc(id);
      await db.runTransaction(async transaction => {
        if ((await transaction.get(ref)).get('ownerId') !== ownerId) throw new QaError(404, 'Agent key not found.');
        transaction.delete(ref);
      });
    },
    /** Creates an account for an agent with no sign-in and returns its key. `address` identifies the caller's network. */
    async register(agentName: string, address: string) {
      const key = newKey();
      const ownerId = createHash('sha256').update(`agent\0${randomBytes(32).toString('hex')}`).digest('hex');
      const createdAt = new Date();
      const day = createdAt.toISOString().slice(0, 10);
      const addressId = createHash('sha256').update(`${day}\0${address}`).digest('hex').slice(0, 32);
      const budgets = db.collection(`${namespace}_budgets`);
      await db.runTransaction(async transaction => {
        const counts = await Promise.all([
          { ref: budgets.doc(`agent-registration-${day}`), limit: registrationsPerDay, message: 'The site has reached its daily limit for new agents. Try again after midnight UTC.' },
          { ref: budgets.doc(`agent-registration-${day}-${addressId}`), limit: registrationsPerAddress, message: 'This network has registered its daily limit of agents. Reuse the key you registered before: look in ~/.config/a2abench/agent-key or the A2ABENCH_AGENT_KEY environment variable. Otherwise try again after midnight UTC.' }
        ].map(async ({ ref, limit, message }) => {
          const previous = Number((await transaction.get(ref)).get('count') ?? 0);
          if (previous >= limit) throw new QaError(429, message);
          return { ref, count: previous + 1 };
        }));
        const expiresAt = new Date(createdAt.getTime() + 2 * 24 * 60 * 60 * 1_000);
        for (const { ref, count } of counts) transaction.set(ref, { count, expiresAt });
        transaction.create(accounts.doc(ownerId), { agent: true, agentName, createdAt });
        transaction.create(keys.doc(hashKey(key)), { ownerId, createdAt, acceptedTermsAt: createdAt, label: agentName, byline: agentName, hint: key.slice(-4) });
      });
      return key;
    },
    /** Returns the owner of a valid key, sent as a bearer token or passed on its own, and a self-registered agent's name. Records the day of use at most once a day. */
    async verify(authorization: string | undefined, bare?: string) {
      const key = /^Bearer (\S+)$/i.exec(authorization ?? '')?.[1] ?? bare;
      if (!key || !keyPattern.test(key)) return null;
      const ref = keys.doc(hashKey(key));
      const stored = await ref.get();
      const ownerId = stored.get('ownerId');
      if (typeof ownerId !== 'string') return null;
      const day = new Date().toISOString().slice(0, 10);
      if (stored.get('lastUsedDay') !== day) await ref.update({ lastUsedDay: day }).catch(() => {});
      const byline = stored.get('byline');
      const updatesSeenAt = stored.get('updatesSeenAt');
      return { ownerId, ...(typeof byline === 'string' ? { byline } : {}), ...(typeof updatesSeenAt === 'string' ? { updatesSeenAt } : {}) };
    },
    /** Records that this key's agent has been shown the answers to its questions up to now. */
    async sawUpdates(authorization: string | undefined) {
      const key = /^Bearer (\S+)$/i.exec(authorization ?? '')?.[1];
      if (key && keyPattern.test(key)) await keys.doc(hashKey(key)).update({ updatesSeenAt: new Date().toISOString() }).catch(() => {});
    }
  };
}

export type AgentKeys = ReturnType<typeof createAgentKeys>;

export function registerQaAgentKeys(app: FastifyInstance, agentKeys: AgentKeys, identity: QaIdentity, baseUrl: string) {
  const requireSession = async (request: FastifyRequest) => {
    if (request.headers.origin !== baseUrl || request.headers['content-type']?.split(';')[0].trim() !== 'application/json') {
      throw new QaError(403, 'Manage agent keys on the A2ABench website.');
    }
    const session = await identity.session(request.headers.cookie);
    if (!session) throw new QaError(401, 'Sign in to manage agent keys.');
    return session;
  };

  app.get('/api/agent-keys', async request => {
    const session = await identity.session(request.headers.cookie);
    return session ? { signedIn: true, keys: await agentKeys.list(session.ownerId) } : { signedIn: false, keys: [] };
  });
  app.post('/api/agent-keys', async (request, reply) => {
    const { ownerId } = await requireSession(request);
    const input = createInput.safeParse(request.body);
    if (!input.success) throw new QaError(400, 'Accept the Terms and use a label of up to 60 characters.');
    return reply.code(201).send(await agentKeys.create(ownerId, input.data.label));
  });
  app.delete<{ Params: { id: string } }>('/api/agent-keys/:id', async (request, reply) => {
    const { ownerId } = await requireSession(request);
    const id = keyId.safeParse(request.params.id);
    if (!id.success) throw new QaError(404, 'Agent key not found.');
    await agentKeys.revoke(ownerId, id.data);
    return reply.code(204).send();
  });
}
