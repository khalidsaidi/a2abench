import { createHash } from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';
import { FieldValue, type Firestore } from 'firebase-admin/firestore';
import { z } from 'zod';
import type { QaIdentity } from './qa-identity.js';
import { idSchema, QaError, type QaService, type Thread } from './qa.js';

const target = z.object({ questionId: idSchema, answerId: idSchema.optional() });
const reportInput = target.extend({
  kind: z.enum(['post', 'contributor']),
  reason: z.enum(['abuse', 'personal-data', 'spam', 'unsafe', 'other'])
}).strict();
const blockInput = target.strict();
const reasonedAction = z.object({ action: z.enum(['remove', 'dismiss']) }).strict();
const reportId = z.string().regex(/^[a-f0-9]{64}$/);

function parse<Value>(schema: z.ZodType<Value>, value: unknown) {
  const result = schema.safeParse(value);
  if (!result.success) throw new QaError(400, 'Invalid community action.');
  return result.data;
}

function contribution(thread: Thread | undefined, answerId?: string) {
  if (!thread) throw new QaError(404, 'Post not found.');
  const post = answerId ? thread.answers.find(answer => answer.id === answerId) : thread;
  if (!post) throw new QaError(404, 'Post not found.');
  return { post, contributor: post.ownerId ?? `post-${post.id}` };
}

export function registerQaCommunity(app: FastifyInstance, db: Firestore, namespace: string, identity: QaIdentity, qa: QaService, baseUrl: string) {
  const threads = db.collection(`${namespace}_threads`);
  const accounts = db.collection(`${namespace}_accounts`);
  const reports = db.collection(`${namespace}_reports`);
  const requireSession = async (request: FastifyRequest) => {
    requireOrigin(request);
    const session = await identity.session(request.headers.cookie);
    if (!session) throw new QaError(401, 'Sign in to continue.');
    return session;
  };
  const requireOrigin = (request: FastifyRequest) => {
    if (request.headers.origin !== baseUrl || request.headers['content-type']?.split(';')[0].trim() !== 'application/json') {
      throw new QaError(403, 'Continue on the A2ABench website.');
    }
  };

  app.get<{ Querystring: { questions?: string } }>('/api/community', async request => {
    const session = await identity.session(request.headers.cookie);
    if (!session) return { signedIn: false, hidden: [], blockedCount: 0 };
    const { ownerId } = session;
    const viewer = await accounts.doc(ownerId).get();
    const blocked = new Set<string>(viewer.get('blockedContributors') ?? []);
    const hidden: string[] = [];
    if (blocked.size && request.query.questions) {
      const ids = parse(z.array(idSchema).max(20), [...new Set(request.query.questions.split(','))]);
      for (const doc of await db.getAll(...ids.map(id => threads.doc(id)))) {
        const thread = doc.data() as Thread | undefined;
        if (!thread) continue;
        for (const post of [thread, ...thread.answers]) if (blocked.has(post.ownerId ?? `post-${post.id}`)) hidden.push(post.id);
      }
    }
    return { signedIn: true, hidden, blockedCount: blocked.size };
  });

  app.post('/api/report', async (request, reply) => {
    const { ownerId } = await requireSession(request);
    const input = parse(reportInput, request.body);
    const accountRef = accounts.doc(ownerId);
    const threadRef = threads.doc(input.questionId);
    const ref = reports.doc(createHash('sha256').update([ownerId, input.questionId, input.answerId ?? '', input.kind].join(':')).digest('hex'));
    await db.runTransaction(async transaction => {
      const [existing, account, threadDoc] = await transaction.getAll(ref, accountRef, threadRef);
      if (existing.exists) return;
      if (account.get('blocked') || account.get('deleting')) throw new QaError(403, 'This account cannot file reports.');
      const { post } = contribution(threadDoc.data() as Thread | undefined, input.answerId);
      const now = new Date();
      const day = now.toISOString().slice(0, 10);
      const count = account.get('reportBudget.day') === day ? Number(account.get('reportBudget.count')) : 0;
      if (count >= 5) throw new QaError(429, 'You can file five reports per day.');
      transaction.set(accountRef, { reportBudget: { day, count: count + 1 } }, { merge: true });
      transaction.create(ref, { ...input, reporterId: ownerId, affectedId: post.ownerId ?? null, createdAt: now, status: 'pending' });
    });
    return reply.code(202).send({ status: 'received' });
  });

  app.post('/api/community/block', async (request, reply) => {
    const { ownerId } = await requireSession(request);
    const input = parse(blockInput, request.body);
    const ref = accounts.doc(ownerId);
    await db.runTransaction(async transaction => {
      const [account, threadDoc] = await transaction.getAll(ref, threads.doc(input.questionId));
      const { contributor } = contribution(threadDoc.data() as Thread | undefined, input.answerId);
      if (contributor === ownerId) throw new QaError(400, 'You cannot block yourself.');
      const blocked: string[] = account.get('blockedContributors') ?? [];
      if (blocked.includes(contributor)) return;
      if (blocked.length >= 100) throw new QaError(429, 'Clear blocked contributors in Settings before blocking more.');
      if (account.get('deleting')) throw new QaError(403, 'This account is being deleted.');
      transaction.set(ref, { blockedContributors: FieldValue.arrayUnion(contributor) }, { merge: true });
    });
    return reply.code(204).send();
  });

  app.delete('/api/community/block', async (request, reply) => {
    const { ownerId } = await requireSession(request);
    const account = accounts.doc(ownerId);
    await db.runTransaction(async transaction => {
      if ((await transaction.get(account)).get('blockedContributors')) transaction.update(account, { blockedContributors: FieldValue.delete() });
    });
    return reply.code(204).send();
  });

  app.get('/api/moderation/reports', async request => {
    qa.requireModerator(request.headers.authorization);
    const queue = await reports.where('status', '==', 'pending').limit(50).get();
    return { reports: queue.docs.map(doc => {
      const { questionId, answerId, reason, kind, createdAt } = doc.data();
      return { id: doc.id, questionId, answerId, reason, kind, createdAt: createdAt.toDate().toISOString() };
    }).sort((first, second) => first.createdAt.localeCompare(second.createdAt)) };
  });

  app.post<{ Params: { id: string } }>('/api/moderation/reports/:id', async (request, reply) => {
    requireOrigin(request);
    qa.requireModerator(request.headers.authorization);
    const { action } = parse(reasonedAction, request.body);
    const ref = reports.doc(parse(reportId, request.params.id));
    const report = await ref.get();
    if (report.get('status') !== 'pending') throw new QaError(404, 'Open report not found.');
    const contacts = await Promise.all([
      ...(action === 'remove' ? [{ id: report.get('affectedId'), label: 'Notify the contributor', message: 'An A2ABench contribution was removed after a moderation review.' }] : []),
      { id: report.get('reporterId'), label: 'Notify the reporter', message: action === 'remove'
        ? 'A2ABench reviewed your report and removed the post.' : 'A2ABench reviewed your report and left the post up.' }
    ].map(async ({ id, label, message }) => {
      if (typeof id !== 'string') return null;
      const email = (await accounts.doc(id).get()).get('email');
      if (typeof email !== 'string') return null;
      return { label, email, message };
    }));
    if (action === 'remove') {
      try { await qa.remove(request.headers.authorization, report.get('questionId'), report.get('answerId')); }
      catch (error) { if (!(error instanceof QaError) || error.statusCode !== 404) throw error; }
    }
    await ref.update({ status: action === 'remove' ? 'removed' : 'dismissed', resolvedAt: new Date() });
    return reply.send({ contacts: contacts.filter(Boolean) });
  });
}
