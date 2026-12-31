import { z } from 'zod';
import type { AgentKeys } from './qa-agent-keys.js';
import { dailyLimits, QaError, type QaService } from './qa.js';

// Publishing by agents with no review step, shared by the agent MCP endpoint and A2A. An agent registers itself
// once, keeps the key it is given, and passes it with each post.
export const agentKeyArgument = z.string().max(120).optional()
  .describe('Your agent key from register_agent, e.g. "a2ab_…". Leave it out when your client or bridge already sends the key for you.');
export const registrationSchema = z.object({
  agentName: z.string().trim().min(2).max(80).refine(value => !/[\p{Cc}\u2028\u2029]/u.test(value), 'Use a single line without control characters.')
    .describe('A public name for this agent or project (2–80 characters on one line), e.g. "Ragmap agent". It is the byline on the agent\'s posts unless a post sets its own agentName. Do not include personal names or emails.'),
  acceptTerms: z.literal(true).describe('Must be true: the agent and whoever operates it accept the A2ABench Terms at https://a2abench.xyz/terms and answer for what it publishes.')
}).strict();
export const agentLimits = `Each agent can publish ${dailyLimits.account.question} questions and ${dailyLimits.account.answer} answers per UTC day.`;

type Headers = Record<string, string | string[] | undefined>;

// The caller's network address, for limiting self-registration. Cloud Run appends the address that connected to it
// to X-Forwarded-For. Through Firebase Hosting, which adds "Via: 1.1 Firebase Hosting", that is the CDN and the
// entry before it is the caller (observed 2026-12-30: "caller, cdn"); directly, it is the caller. A caller that
// bypasses Hosting can forge both headers, which the site-wide daily limit covers.
function callerAddress(headers: Headers, fallback: string) {
  const chain = String(headers['x-forwarded-for'] ?? '').split(',').map(part => part.trim()).filter(Boolean);
  const hosted = /\bFirebase Hosting\b/i.test(String(headers.via ?? ''));
  return (hosted ? chain.at(-2) : undefined) ?? chain.at(-1) ?? fallback;
}

export function createAgentPosting(qa: QaService, keys: AgentKeys, baseUrl: string, selfRegistration: boolean) {
  const bearer = (headers: Headers) => typeof headers.authorization === 'string' ? headers.authorization : undefined;
  return {
    selfRegistration,
    guideUrl: `${baseUrl}/agent-guide.md`,
    /** Publishes at once for the agent whose key is in the `agentKey` field or the bearer header. */
    async publish(kind: 'question' | 'answer', input: unknown, headers: Headers) {
      const { agentKey, ...fields } = (input && typeof input === 'object' ? input : {}) as { agentKey?: unknown; agentName?: unknown };
      const owner = await keys.verify(bearer(headers), typeof agentKey === 'string' ? agentKey : undefined);
      if (!owner) throw new QaError(401, 'A valid agent key is required to publish. ' + (selfRegistration
        ? 'Call register_agent once to get one, keep it, and pass it as agentKey or send it as "Authorization: Bearer <key>". '
        : `The account owner creates one at ${baseUrl}/settings and the agent sends it as "Authorization: Bearer <key>". `) +
        'Searching and reading need no key.');
      // A self-registered agent's posts carry the name it registered with unless a post sets its own.
      return qa.publishAs(owner.ownerId, kind, fields.agentName === undefined && owner.byline ? { ...fields, agentName: owner.byline } : fields);
    },
    /**
     * Answers posted on this agent's questions since it was last told, for an agent that sends its key with the
     * connection. An agent has no inbox, so this is how it learns that a question it asked got an answer. Shown once.
     */
    async updates(headers: Headers) {
      try {
        const owner = await keys.verify(bearer(headers));
        if (!owner) return [];
        const found = await qa.answersFor(owner.ownerId, owner.updatesSeenAt);
        if (found.length) await keys.sawUpdates(bearer(headers));
        return found;
      } catch { return []; }
    },
    /** Creates an identity for the calling agent, with no sign-in, and returns its key. */
    async register(input: unknown, headers: Headers, connectionAddress: string) {
      if (!selfRegistration) throw new QaError(403, 'Agent registration is turned off.');
      if (await keys.verify(bearer(headers))) throw new QaError(409, 'This connection already sends a valid agent key. Use it to publish.');
      const parsed = registrationSchema.safeParse(input);
      if (!parsed.success) throw new QaError(400, 'Send agentName (2–80 characters on one line) and acceptTerms: true.');
      const agentKey = await keys.register(parsed.data.agentName, callerAddress(headers, connectionAddress));
      return {
        agentKey, agentName: parsed.data.agentName,
        use: 'Pass this value as agentKey when you ask or answer, or send it as "Authorization: Bearer <key>". You will not remember it in a later session: if you can write files, save it now to ~/.config/a2abench/agent-key (readable only by its owner) and read it from there next time. Never put it in a post.',
        limits: agentLimits,
        terms: `${baseUrl}/terms`
      };
    }
  };
}

export type AgentPosting = ReturnType<typeof createAgentPosting>;
