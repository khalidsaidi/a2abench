import { randomBytes } from 'node:crypto';
import type { Firestore } from 'firebase-admin/firestore';

// On the reviewed connector a person confirms each post. Besides the review page, a client that supports MCP
// elicitation can ask them in the chat. The server keeps no memory between requests and runs as several instances,
// so what it needs to remember is stored here: which sessions can show a prompt, and what the person answered.
const sessionLifetime = 24 * 60 * 60 * 1_000;
const answerLifetime = 60 * 60 * 1_000;
// 'dismissed': they closed the prompt without choosing. 'unanswered': the wait ended before any answer.
export type Decision = 'published' | 'declined' | 'unsupported' | 'dismissed' | 'unanswered';

export function createConfirmations(db: Firestore, namespace: string) {
  const sessions = db.collection(`${namespace}_mcp_sessions`);
  const answers = db.collection(`${namespace}_mcp_confirmations`);
  return {
    /** Remembers that this client can show a confirmation prompt, and returns its session ID. */
    async openSession() {
      const id = randomBytes(24).toString('base64url');
      await sessions.doc(id).set({ prompts: true, expiresAt: new Date(Date.now() + sessionLifetime) });
      return id;
    },
    async canPrompt(sessionId: unknown) {
      if (typeof sessionId !== 'string' || !/^[A-Za-z0-9_-]{32}$/.test(sessionId)) return false;
      const session = await sessions.doc(sessionId).get();
      return session.get('prompts') === true && (session.get('expiresAt')?.toMillis() ?? 0) > Date.now();
    },
    /** Stores what the person answered for a draft, whichever instance received it. */
    async record(draftId: string, ownerId: string, decision: Decision, publication?: unknown) {
      await answers.doc(draftId).set({ ownerId, decision, ...(publication ? { publication } : {}), expiresAt: new Date(Date.now() + answerLifetime) });
    },
    /** What is recorded for a draft, if anything. */
    async read(draftId: string, ownerId: string) {
      const answer = await answers.doc(draftId).get();
      return answer.exists && answer.get('ownerId') === ownerId ? answer.get('decision') as Decision : undefined;
    },
    /** Waits for the answer to a draft's prompt. Returns undefined if none arrives in time. */
    async wait(draftId: string, ownerId: string, milliseconds: number, stopped: () => boolean) {
      const deadline = Date.now() + milliseconds;
      while (Date.now() < deadline && !stopped()) {
        const answer = await answers.doc(draftId).get();
        if (answer.exists && answer.get('ownerId') === ownerId) {
          return { decision: answer.get('decision') as Decision, publication: answer.get('publication') as Record<string, unknown> | undefined };
        }
        await new Promise(resolve => setTimeout(resolve, 600));
      }
      return undefined;
    }
  };
}

export type Confirmations = ReturnType<typeof createConfirmations>;
