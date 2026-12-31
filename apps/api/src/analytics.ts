export type McpTool = 'search_questions' | 'get_question' | 'ask_question' | 'submit_answer' | 'register_agent' | 'publish_draft';
type PublishEvent = 'question_published' | 'answer_published';
type UsageEvent =
  | { name: `mcp_${McpTool}`; params: { surface: 'mcp'; outcome: 'ok' | 'error' } }
  | { name: PublishEvent; params: { surface: 'api' | 'mcp'; outcome: 'ok' } };

export type TrackUsage = (events: UsageEvent[]) => Promise<void>;

export function createUsageTracking(measurementId?: string, apiSecret?: string): TrackUsage {
  if (!measurementId || !apiSecret) return async () => {};

  const endpoint = new URL('https://www.google-analytics.com/mp/collect');
  endpoint.searchParams.set('measurement_id', measurementId);
  endpoint.searchParams.set('api_secret', apiSecret);

  return async (events) => {
    try {
      await fetch(endpoint, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          client_id: '1.1',
          consent: { ad_user_data: 'DENIED', ad_personalization: 'DENIED' },
          events
        }),
        signal: AbortSignal.timeout(500)
      });
    } catch {}
  };
}
