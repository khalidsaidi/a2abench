import { randomBytes } from 'node:crypto';
import type { FastifyBaseLogger, FastifyInstance } from 'fastify';
import { getAuth } from 'firebase-admin/auth';
import { FieldValue, type Firestore, type Query } from 'firebase-admin/firestore';
import type { AppleTokens } from './qa-apple.js';
import type { QaIdentity } from './qa-identity.js';
import { indexThread, QaError, type Thread } from './qa.js';

type Login = { ownerId: string; email?: string; firebaseUid?: string; appleRefreshToken?: string };

export function createQaAccounts(db: Firestore, namespace: string, appleTokens: AppleTokens) {
  const accounts = db.collection(`${namespace}_accounts`);
  const threads = db.collection(`${namespace}_threads`);
  const drafts = db.collection(`${namespace}_drafts`);
  const budgets = db.collection(`${namespace}_budgets`);
  const oauth = db.collection(`${namespace}_oauth`);
  const reports = db.collection(`${namespace}_reports`);
  const subscriptions = db.collection(`${namespace}_push`);

  async function deleteMatching(query: Query) {
    for (;;) {
      const group = await query.limit(300).get();
      if (group.empty) return;
      const batch = db.batch();
      for (const doc of group.docs) batch.delete(doc.ref);
      await batch.commit();
      if (group.size < 300) return;
    }
  }

  return {
    async signIn({ ownerId, ...details }: Login) {
      const ref = accounts.doc(ownerId);
      return db.runTransaction(async transaction => {
        const account = await transaction.get(ref);
        if (account.get('deleting')) throw new QaError(409, 'Account deletion is in progress. Try again later.');
        const sessionKey = account.get('sessionKey') ?? randomBytes(24).toString('base64url');
        transaction.set(ref, { ...details, sessionKey }, { merge: true });
        return sessionKey as string;
      });
    },
    async sessionKey(ownerId: string) {
      const account = await accounts.doc(ownerId).get();
      return account.get('sessionKey') as string | undefined;
    },
    async writerExists(ownerId: string) {
      const account = await accounts.doc(ownerId).get();
      return account.exists && !account.get('deleting');
    },
    async delete(ownerId: string, sessionKey: string, log: FastifyBaseLogger) {
      const accountRef = accounts.doc(ownerId);
      const { firebaseUid, appleRefreshToken } = await db.runTransaction(async transaction => {
        const account = await transaction.get(accountRef);
        if (account.get('sessionKey') !== sessionKey) throw new QaError(401, 'Sign in again to delete this account.');
        transaction.update(accountRef, { deleting: true });
        return {
          firebaseUid: account.get('firebaseUid') as string | undefined,
          appleRefreshToken: account.get('appleRefreshToken') as string | undefined
        };
      });
      // Ends the account's Sign in with Apple access. Deletion continues if Apple cannot be reached.
      if (appleRefreshToken) {
        try {
          if (!appleTokens) throw new Error('Apple sign-in key is not configured');
          await appleTokens.revoke(appleRefreshToken);
        } catch (error) { log.error({ reason: (error as Error).message }, 'Apple sign-in access was not revoked'); }
      }

      for (const doc of (await threads.select('ownerId', 'answers').get()).docs) {
        const answers: Thread['answers'] = doc.get('answers') ?? [];
        if (doc.get('ownerId') !== ownerId && !answers.some(answer => answer.ownerId === ownerId)) continue;
        await db.runTransaction(async transaction => {
          const thread = (await transaction.get(doc.ref)).data() as Thread | undefined;
          if (!thread) return;
          if (thread.ownerId === ownerId) transaction.delete(doc.ref);
          else {
            const updated = indexThread({ ...thread, answers: thread.answers.filter(answer => answer.ownerId !== ownerId) });
            transaction.set(doc.ref, { ...updated, unansweredSince: updated.answers.length ? FieldValue.delete() : updated.publishedAt }, { merge: true });
          }
        });
      }
      for (const doc of (await accounts.where('blockedContributors', 'array-contains', ownerId).select().get()).docs) {
        await doc.ref.update({ blockedContributors: FieldValue.arrayRemove(ownerId) });
      }
      await Promise.all([
        deleteMatching(drafts.where('ownerId', '==', ownerId)),
        deleteMatching(db.collection(`${namespace}_agent_keys`).where('ownerId', '==', ownerId)),
        deleteMatching(subscriptions.where('ownerId', '==', ownerId)),
        deleteMatching(reports.where('reporterId', '==', ownerId)),
        deleteMatching(reports.where('affectedId', '==', ownerId)),
        deleteMatching(db.collection(`${namespace}_push_events`).where('ownerId', '==', ownerId)),
        ...['accountId', 'login.accountId', 'session.accountId', 'result.login.accountId', 'lastSubmission.login.accountId']
          .map(field => deleteMatching(oauth.where(`payload.${field}`, '==', ownerId))),
        deleteMatching(budgets.where('ownerId', '==', ownerId))
      ]);
      if (firebaseUid) {
        try { await getAuth().deleteUser(firebaseUid); }
        catch (error) { if ((error as { code?: string }).code !== 'auth/user-not-found') throw error; }
      }
      await db.runTransaction(async transaction => {
        if ((await transaction.get(accountRef)).get('sessionKey') === sessionKey) transaction.delete(accountRef);
      });
    }
  };
}

export type QaAccounts = ReturnType<typeof createQaAccounts>;

export function registerQaAccounts(app: FastifyInstance, accounts: QaAccounts, identity: QaIdentity, baseUrl: string) {
  app.delete('/api/account', async (request, reply) => {
    if (request.headers.origin !== baseUrl || request.headers['content-type']?.split(';')[0].trim() !== 'application/json') {
      throw new QaError(403, 'Open the A2ABench account deletion page.');
    }
    const session = await identity.session(request.headers.cookie);
    if (!session) throw new QaError(401, 'Sign in before deleting your account.');
    if ((request.body as { confirmation?: unknown } | undefined)?.confirmation !== 'DELETE') {
      throw new QaError(400, 'Type DELETE to confirm.');
    }
    await accounts.delete(session.ownerId, session.sessionKey, request.log);
    return reply.header('Set-Cookie', identity.clearSession()).code(204).send();
  });
}
