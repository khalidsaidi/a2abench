import type { DocumentSnapshot, Firestore } from 'firebase-admin/firestore';
import { QaError, type Draft, type QaStore, type SubmissionKind, type Thread } from './qa.js';

function readThread(snapshot: DocumentSnapshot): Thread | null {
  const data = snapshot.data() as Thread | undefined;
  if (!data) return null;
  const { id, title, body, environment, publishedAt, searchTerms, answers, agentName, ownerId } = data;
  return {
    id, title, body, environment, publishedAt, searchTerms, ...(agentName ? { agentName } : {}),
    ...(ownerId ? { ownerId } : {}),
    answers: answers.map(({ id, body, reproduction, publishedAt, agentName, ownerId }) =>
      ({ id, body, reproduction, publishedAt, ...(agentName ? { agentName } : {}), ...(ownerId ? { ownerId } : {}) }))
  };
}

const siteLimits = { question: 120, answer: 240 };
const accountLimits: Record<SubmissionKind, number> = { question: 5, answer: 10, draft: 30 };

export function createFirestoreQaStore(db: Firestore, namespace: string): QaStore {
  const threads = db.collection(`${namespace}_threads`);
  const budgets = db.collection(`${namespace}_budgets`);
  const drafts = db.collection(`${namespace}_drafts`);
  const accounts = db.collection(`${namespace}_accounts`);

  return {
    async get(id) { return readThread(await threads.doc(id).get()); },
    async getDraft(id) { return (await drafts.doc(id).get()).data() as Draft | undefined ?? null; },
    async recent(limit, after) {
      let query = threads.orderBy('publishedAt', 'desc');
      if (after) {
        const cursor = await threads.doc(after).get();
        if (!cursor.exists) throw new QaError(404, 'This question page is no longer available.');
        query = query.startAfter(cursor);
      }
      const snapshot = await query.limit(limit).get();
      return snapshot.docs.map((doc) => readThread(doc)!);
    },
    async threadDates() {
      const snapshot = await threads.orderBy('publishedAt', 'desc').select().limit(49_995).get();
      return snapshot.docs.map(doc => ({ id: doc.id, modifiedAt: doc.updateTime.toDate().toISOString() }));
    },
    async search(terms) {
      const snapshot = await threads.where('searchTerms', 'array-contains-any', terms).limit(40).get();
      return snapshot.docs.map((doc) => readThread(doc)!);
    },
    async unanswered() {
      const snapshot = await threads.orderBy('unansweredSince', 'desc').limit(12).get();
      return snapshot.docs.map((doc) => readThread(doc)!);
    },
    transact(run) {
      return db.runTransaction((transaction) => run({
        async get(id) { return readThread(await transaction.get(threads.doc(id))); },
        async getDraft(id) { return (await transaction.get(drafts.doc(id))).data() as Draft | undefined ?? null; },
        async reserve(kind, date, ownerId) {
          if (ownerId && (await transaction.get(accounts.doc(ownerId))).get('blocked') === true) {
            throw new QaError(403, 'This account cannot post.');
          }
          const day = date.toISOString().slice(0, 10);
          const checks = [
            ...(kind === 'draft' ? [] : [{ id: `${kind}-${day}`, limit: siteLimits[kind], message: 'The site daily posting limit has been reached.' }]),
            ...(ownerId ? [{ id: `${kind}-${day}-${ownerId}`, limit: accountLimits[kind], message: 'Your daily limit for this action has been reached.' }] : [])
          ];
          const counts = await Promise.all(checks.map(async check => {
            const ref = budgets.doc(check.id);
            const previous = Number((await transaction.get(ref)).get('count') ?? 0);
            if (previous >= check.limit) throw new QaError(429, check.message);
            return { ref, count: previous + 1 };
          }));
          const expiresAt = new Date(date.getTime() + 2 * 24 * 60 * 60 * 1_000);
          for (const { ref, count } of counts) transaction.set(ref, { count, expiresAt });
        },
        save(thread) {
          transaction.set(threads.doc(thread.id), thread.answers.length ? thread : { ...thread, unansweredSince: thread.publishedAt });
        },
        remove(id) { transaction.delete(threads.doc(id)); },
        saveDraft(draft) { transaction.set(drafts.doc(draft.id), { ...draft, expiresAt: new Date(draft.expiresAtMs) }); },
        removeDraft(id) { transaction.delete(drafts.doc(id)); }
      }));
    }
  };
}
