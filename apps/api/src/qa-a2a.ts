import { randomUUID } from 'node:crypto';
import { A2A_PROTOCOL_VERSION, A2A_VERSION_HEADER, AGENT_CARD_PATH, Message, Role, type AgentCard } from '@a2a-js/sdk';
import { UnsupportedOperationError } from '@a2a-js/sdk/errors';
import {
  AgentEvent, DefaultRequestHandler, InMemoryTaskStore, JsonRpcTransportHandler, ServerCallContext,
  validateVersion, type AgentExecutor
} from '@a2a-js/sdk/server';
import type { FastifyInstance } from 'fastify';
import { QaError, searchSchema, SERVICE_VERSION, type QaService } from './qa.js';

const rpcPath = '/a2a/v1';
const noFix = 'No matching published fix found in A2ABench.';

async function findKnownFix(qa: Pick<QaService, 'search' | 'get'>, query: string) {
  try {
    const { results } = await qa.search({ query });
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

export function registerQaA2a(app: FastifyInstance, qa: Pick<QaService, 'search' | 'get'>, baseUrl: string) {
  const card: AgentCard = {
    name: 'A2ABench',
    description: 'Searches published developer Q&A for a known fix and returns its reproduction check and citation. Does not post or run commands.',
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
    defaultInputModes: ['text/plain'],
    defaultOutputModes: ['text/plain'],
    skills: [{
      id: 'find_known_fix',
      name: 'Find a known fix',
      description: 'Send a short error, tool name, or version as plain text. Returns a published answer and a citation, or no match.',
      tags: ['developer-tools', 'troubleshooting'],
      examples: ['Ragmap MCP HTTP 406'],
      inputModes: ['text/plain'],
      outputModes: ['text/plain'],
      securityRequirements: []
    }]
  };
  const executor: AgentExecutor = {
    async execute({ userMessage, contextId }, bus) {
      const [part] = userMessage.parts;
      const query = searchSchema.safeParse({
        query: userMessage.role === Role.ROLE_USER && userMessage.parts.length === 1 && part?.content?.$case === 'text'
          ? part.content.value
          : ''
      });
      const text = query.success && query.data.query
        ? await findKnownFix(qa, query.data.query)
        : 'Send a single plain-text error, tool name, or version (2–240 characters).';
      bus.publish(AgentEvent.message(Message.fromJSON({
        messageId: randomUUID(), contextId, role: 'ROLE_AGENT', parts: [{ text }]
      })));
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
      const response = await transport.handle(request.body, context);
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
