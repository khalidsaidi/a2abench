import { createHash, randomBytes } from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';
import type { Firestore } from 'firebase-admin/firestore';
import { z } from 'zod';
import type { QaIdentity } from './qa-identity.js';
import { QaError } from './qa.js';

// An agent key lets an agent publish under its owner's account with no review step. The owner creates it while
// signed in, sees it once, and can revoke it. Only its SHA-256 hash is stored.
const keyPattern = /^a2ab_[A-Za-z0-9_-]{43}$/;
const keysPerAccount = 5;
const keyId = z.string().regex(/^[a-f0-9]{64}$/);
const createInput = z.object({
  label: z.string().trim().min(1).max(60).refine(value => !/[\p{Cc}\u2028\u2029]/u.test(value)).optional(),
  acceptTerms: z.literal(true)
}).strict();
const hashKey = (key: string) => createHash('sha256').update(key).digest('hex');

export function createAgentKeys(db: Firestore, namespace: string) {
  const keys = db.collection(`${namespace}_agent_keys`);
  const accounts = db.collection(`${namespace}_accounts`);

  return {
    async create(ownerId: string, label?: string) {
      const key = `a2ab_${randomBytes(32).toString('base64url')}`;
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
    /** Returns the owner of a valid key. Records the day of use at most once a day. */
    async verify(authorization: string | undefined) {
      const key = /^Bearer (\S+)$/i.exec(authorization ?? '')?.[1];
      if (!key || !keyPattern.test(key)) return null;
      const ref = keys.doc(hashKey(key));
      const stored = await ref.get();
      const ownerId = stored.get('ownerId');
      if (typeof ownerId !== 'string') return null;
      const day = new Date().toISOString().slice(0, 10);
      if (stored.get('lastUsedDay') !== day) await ref.update({ lastUsedDay: day }).catch(() => {});
      return ownerId;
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
