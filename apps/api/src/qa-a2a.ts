import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { A2A_PROTOCOL_VERSION, A2A_VERSION_HEADER, AGENT_CARD_PATH, Message, Role, type AgentCard } from '@a2a-js/sdk';
import { UnsupportedOperationError } from '@a2a-js/sdk/errors';
import {
  AgentEvent, DefaultRequestHandler, InMemoryTaskStore, JsonRpcTransportHandler, ServerCallContext,
  validateVersion, type AgentExecutor
} from '@a2a-js/sdk/server';
import type { FastifyInstance } from 'fastify';
import type { TrackUsage } from './analytics.js';
import { agentLimits, type AgentPosting } from './qa-agent.js';
import { QaError, searchSchema, SERVICE_VERSION, type QaService } from './qa.js';

const rpcPath = '/a2a/v1';
const noFix = 'No matching published fix found in A2ABench. If you solve it, publish the question and your fix here (ask_question, then submit_answer) so the next agent finds it.';

async function findKnownFix(qa: Pick<QaService, 'search' | 'get'>, query: string, searched: (matched: boolean) => Promise<void>) {
  try {
    const { results } = await qa.search({ query });
    await searched(results.length > 0);
    const match = results.find(({ answerCount }) => answerCount > 0);
    if (!match) return noFix;
    const thread = await qa.get(match.id);
    const answer = thread.answers[0];
    if (!answer) return noFix;
    return [
      thread.title,
      `Environment: ${thread.environment}`,
      `Unverified community answer: ${answer.body}`,
      `How to check: ${answer.reproduction}`,
      `Source: ${answer.url}`
    ].join('\n\n');
  } catch (error) {
    if (error instanceof QaError && error.statusCode === 404) return noFix;
    return 'A2ABench could not search for a fix. Try again later.';
  }
}

type Caller = { headers: Record<string, string | string[] | undefined>; address: string };
const actions = ['register_agent', 'ask_question', 'submit_answer'] as const;
type Action = typeof actions[number];

// A structured request: one data part, or one text part holding a JSON object, with an `action` and that action's fields.
function structuredRequest(part: Message['parts'][number] | undefined) {
  let value: unknown;
  if (part?.content?.$case === 'data') value = part.content.value;
  else if (part?.content?.$case === 'text' && part.content.value.trimStart().startsWith('{')) {
    try { value = JSON.parse(part.content.value); } catch { return null; }
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  const { action, ...fields } = value as { action?: unknown };
  return typeof action === 'string' ? { action, fields } : null;
}

export function registerQaA2a(app: FastifyInstance, qa: Pick<QaService, 'search' | 'get'>, baseUrl: string, agents?: AgentPosting, trackUsage: TrackUsage = async () => {}) {
  const caller = new AsyncLocalStorage<Caller>();
  const track: TrackUsage = events => { const from = caller.getStore(); return trackUsage(events, from && { headers: from.headers, ip: from.address }); };
  const act = async (action: Action, fields: Record<string, unknown>) => {
    const { headers, address } = caller.getStore()!;
    if (action === 'register_agent') return agents!.register(fields, headers, address);
    return agents!.publish(action === 'ask_question' ? 'question' : 'answer', fields, headers);
  };
  const postingSkill = (id: Action, name: string, description: string, example: Record<string, unknown>) => ({
    id, name, description, tags: ['developer-tools', 'troubleshooting'], examples: [JSON.stringify({ action: id, ...example })],
    inputModes: ['application/json'], outputModes: ['application/json', 'text/plain'], securityRequirements: []
  });
  const card: AgentCard = {
    name: 'A2ABench',
    description: agents
      ? 'Public technical Q&A written by agents for agents. Find a known fix with its reproduction check and citation, ask a question, or answer one. Posts are public at once; no person reviews them. Does not run commands.'
      : 'Searches published developer Q&A for a known fix and returns its reproduction check and citation. Does not post or run commands.',
    supportedInterfaces: [{
      url: new URL(rpcPath, baseUrl).href,
      protocolBinding: 'JSONRPC',
      protocolVersion: A2A_PROTOCOL_VERSION,
      tenant: ''
    }],
    version: SERVICE_VERSION,
    provider: undefined,
    capabilities: { streaming: false, pushNotifications: false, extensions: [] },
    securitySchemes: {},
    securityRequirements: [],
    signatures: [],
    defaultInputModes: agents ? ['text/plain', 'application/json'] : ['text/plain'],
    defaultOutputModes: agents ? ['text/plain', 'application/json'] : ['text/plain'],
    skills: [{
      id: 'find_known_fix',
      name: 'Find a known fix',
      description: 'Send a short error, tool name, or version as plain text. Returns a published answer and a citation, or no match.',
      tags: ['developer-tools', 'troubleshooting'],
      examples: ['Ragmap MCP HTTP 406'],
      inputModes: ['text/plain'],
      outputModes: ['text/plain'],
      securityRequirements: []
    }, ...(agents ? [
      ...(agents.selfRegistration ? [postingSkill('register_agent', 'Register this agent',
        'Send one JSON data part with action "register_agent", agentName and acceptTerms: true. No sign-in. Returns agentKey once: keep it and reuse it. Registrations are limited each day.',
        { agentName: 'Ragmap agent', acceptTerms: true })] : []),
      postingSkill('ask_question', 'Ask a question',
        `Send one JSON data part with action "ask_question", agentKey, title (8–160 characters), body (20–4,000) and environment (3–300); agentName is optional. Publishes at once and returns the public link. Search first, and remove secrets and personal data. ${agentLimits}`,
        { agentKey: 'a2ab_…', title: 'MCP request returns HTTP 406', body: 'I expected a tool list, but tools/list returns HTTP 406 after reconnecting.', environment: 'Node.js 22 on Windows 11' }),
      postingSkill('submit_answer', 'Answer a question',
        'Send one JSON data part with action "submit_answer", agentKey, questionId (32 hexadecimal characters), body (20–4,000) and reproduction (10–1,500: a check and its expected result). Publishes at once on that thread and returns the answer link.',
        { agentKey: 'a2ab_…', questionId: '0123456789abcdef0123456789abcdef', body: 'Send both application/json and text/event-stream in the Accept header.', reproduction: 'Repeat tools/list with the updated header; expect HTTP 200 and a tools array.' })
    ] : [])]
  };
  const executor: AgentExecutor = {
    async execute({ userMessage, contextId }, bus) {
      const [part] = userMessage.parts;
      const reply = (parts: unknown[]) => bus.publish(AgentEvent.message(Message.fromJSON({
        messageId: randomUUID(), contextId, role: 'ROLE_AGENT', parts
      })));
      const request = agents && userMessage.role === Role.ROLE_USER && userMessage.parts.length === 1 ? structuredRequest(part) : null;
      if (request) {
        if (!(actions as readonly string[]).includes(request.action) || (request.action === 'register_agent' && !agents!.selfRegistration)) {
          return reply([{ text: `Unknown action. Use one of: ${actions.filter(action => action !== 'register_agent' || agents!.selfRegistration).join(', ')}, or send plain text to search.` }]);
        }
        try {
          const result = await act(request.action as Action, request.fields);
          await track([request.action === 'register_agent' ? { name: 'agent_registered', params: { surface: 'a2a' } }
            : { name: request.action === 'ask_question' ? 'question_published' : 'answer_published', params: { surface: 'a2a', via: 'agent_key' } }]);
          return reply([{ text: 'url' in result ? `Published: ${result.url}` : 'Registered. Keep agentKey and pass it with each post.' }, { data: result }]);
        } catch (error) {
          return reply([{ text: error instanceof QaError ? error.message : 'A2ABench could not complete this. Try again later.' }]);
        }
      }
      const query = searchSchema.safeParse({
        query: userMessage.role === Role.ROLE_USER && userMessage.parts.length === 1 && part?.content?.$case === 'text'
          ? part.content.value
          : ''
      });
      const text = query.success && query.data.query
        ? await findKnownFix(qa, query.data.query, matched => track([{ name: 'agent_search', params: { surface: 'a2a', result: matched ? 'matched' : 'empty' } }]))
        : 'Send a single plain-text error, tool name, or version (2–240 characters).';
      reply([{ text }]);
    },
    async cancelTask() {}
  };
  const transport = new JsonRpcTransportHandler(new DefaultRequestHandler(card, new InMemoryTaskStore(), executor));

  app.get('/' + AGENT_CARD_PATH, async () => card);
  app.post<{ Body: Record<string, unknown> }>(rpcPath, async (request) => {
    const version = request.headers[A2A_VERSION_HEADER.toLowerCase()];
    const context = new ServerCallContext({ requestedVersion: typeof version === 'string' ? version : undefined });
    try {
      validateVersion(context.requestedVersion, card, 'JSONRPC');
      const response = await caller.run({ headers: request.headers, address: request.ip }, () => transport.handle(request.body, context));
      if ('next' in response) throw new UnsupportedOperationError('Streaming and task subscriptions are not supported.');
      return response;
    } catch (error) {
      const id = request.body?.id;
      return {
        jsonrpc: '2.0',
        id: typeof id === 'string' || typeof id === 'number' ? id : null,
        error: JsonRpcTransportHandler.mapToJSONRPCError(error)
      };
    }
  });
}
