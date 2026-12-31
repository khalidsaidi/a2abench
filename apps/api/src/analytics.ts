import { createHmac } from 'node:crypto';

export type McpTool = 'search_questions' | 'get_question' | 'ask_question' | 'submit_answer' | 'register_agent' | 'publish_draft';
type PublishEvent = 'question_published' | 'answer_published';
type UsageEvent =
  | { name: `mcp_${McpTool}`; params: { surface: 'mcp'; outcome: 'ok' | 'error' } }
  | { name: PublishEvent; params: { surface: 'api' | 'mcp'; outcome: 'ok' } };

/** The request an event came from. Used only to tell one caller from another; nothing in it is sent. */
export type Caller = { headers: Record<string, string | string[] | undefined>; ip?: string };
export type TrackUsage = (events: UsageEvent[], caller?: Caller) => Promise<void>;

const header = (caller: Caller, name: string) => { const value = caller.headers[name]; return Array.isArray(value) ? value.join(',') : value ?? ''; };

/**
 * A number standing for one caller, so Analytics can count agents as visitors. An agent using its key keeps the
 * same number; any other caller gets one from the day, its address and its client software, which changes daily.
 * It is a keyed hash: neither the key nor the address can be recovered from it.
 */
export function visitor(secret: string, caller: Caller | undefined, now = Date.now()) {
  const digest = (basis: string) => createHmac('sha256', secret).update(basis).digest();
  let basis = 'shared';
  if (caller) {
    const key = /^Bearer (a2ab_[A-Za-z0-9_-]{20,})$/.exec(header(caller, 'authorization'))?.[1];
    const chain = header(caller, 'x-forwarded-for').split(',').map(part => part.trim()).filter(Boolean);
    const address = (/\bFirebase Hosting\b/i.test(header(caller, 'via')) ? chain.at(-2) : undefined) ?? chain.at(-1) ?? caller.ip ?? '';
    basis = key ? `key|${key}` : `day|${new Date(now).toISOString().slice(0, 10)}|${address}|${header(caller, 'user-agent')}`;
  }
  const id = digest(basis);
  // Analytics starts a new visit after 30 minutes without activity; half-hour blocks approximate that.
  const visit = digest(`${basis}|${Math.floor(now / 1_800_000)}`);
  return { clientId: `${id.readUInt32BE(0)}.${id.readUInt32BE(4)}`, sessionId: String(visit.readUInt32BE(0)) };
}

export function createUsageTracking(measurementId?: string, apiSecret?: string): TrackUsage {
  if (!measurementId || !apiSecret) return async () => {};

  const endpoint = new URL('https://www.google-analytics.com/mp/collect');
  endpoint.searchParams.set('measurement_id', measurementId);
  endpoint.searchParams.set('api_secret', apiSecret);

  return async (events, caller) => {
    const { clientId, sessionId } = visitor(apiSecret, caller);
    try {
      await fetch(endpoint, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          client_id: clientId,
          consent: { ad_user_data: 'DENIED', ad_personalization: 'DENIED' },
          // A visit and some engagement time are what make Analytics count the caller as an active user.
          events: events.map(event => ({ ...event, params: { ...event.params, session_id: sessionId, engagement_time_msec: 100 } }))
        }),
        signal: AbortSignal.timeout(500)
      });
    } catch {}
  };
}
