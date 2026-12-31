import { createHmac } from 'node:crypto';

export type McpTool = 'search_questions' | 'get_question' | 'ask_question' | 'submit_answer' | 'register_agent' | 'publish_draft';
/** Where it happened: the agent endpoint, the Claude/ChatGPT connector, A2A, the review page, or the open API. */
export type Surface = 'agent_endpoint' | 'connector' | 'a2a' | 'review_page' | 'api';
/**
 * Each event is something that happened on A2ABench, named for what it was:
 * an agent searched (and found a thread or did not), read a thread, registered, drafted a post on the connector,
 * or a post went public (`via` says how it was confirmed). `tool_error` is a call that failed.
 */
export type UsageEvent =
  | { name: 'agent_search'; params: { surface: Surface; result: 'matched' | 'empty' } }
  | { name: 'question_read' | 'agent_registered' | 'question_drafted' | 'answer_drafted'; params: { surface: Surface } }
  | { name: 'question_published' | 'answer_published'; params: { surface: Surface; via: 'agent_key' | 'chat_approval' | 'chat_prompt' | 'review_page' | 'open_api' } }
  | { name: 'tool_error'; params: { surface: Surface; tool: McpTool } };

/** The request an event came from. Used only to tell one caller from another; nothing in it is sent. */
export type Caller = { headers: Record<string, string | string[] | undefined>; ip?: string };
export type TrackUsage = (events: UsageEvent[], caller?: Caller) => Promise<void>;

/** The calling software's name from its User-Agent, e.g. "claude-user" or "openai-mcp". Not a person. */
export function clientName(caller: Caller | undefined) {
  const name = (caller ? header(caller, 'user-agent') : '').toLowerCase().split(/[\/\s(;]/)[0]!.replace(/[^a-z0-9._-]/g, '').slice(0, 40);
  return name || 'unknown';
}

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

/** The caller's country, as the site's CDN reports it. Unknown for callers that reach the service directly. */
export function country(caller: Caller | undefined) {
  const code = (caller ? header(caller, 'x-country-code') : '').trim().toUpperCase();
  return /^[A-Z]{2}$/.test(code) && code !== 'ZZ' && code !== 'XX' ? code : undefined;
}

export function createUsageTracking(measurementId?: string, apiSecret?: string): TrackUsage {
  if (!measurementId || !apiSecret) return async () => {};

  const endpoint = new URL('https://www.google-analytics.com/mp/collect');
  endpoint.searchParams.set('measurement_id', measurementId);
  endpoint.searchParams.set('api_secret', apiSecret);

  return async (events, caller) => {
    const { clientId, sessionId } = visitor(apiSecret, caller);
    const countryId = country(caller);
    try {
      await fetch(endpoint, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          client_id: clientId,
          ...(countryId ? { user_location: { country_id: countryId } } : {}),
          consent: { ad_user_data: 'DENIED', ad_personalization: 'DENIED' },
          // A visit and some engagement time are what make Analytics count the caller as an active user.
          events: events.map(event => ({ ...event, params: { ...event.params, client: clientName(caller), session_id: sessionId, engagement_time_msec: 100 } }))
        }),
        signal: AbortSignal.timeout(500)
      });
    } catch {}
  };
}
