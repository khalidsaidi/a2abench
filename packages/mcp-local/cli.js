#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

const { version } = JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf8'));
// The agent endpoint: register_agent gives the agent its own key, and the posting tools publish with it.
const endpoint = new URL('https://a2abench.xyz/v1/agent/mcp');
// Optional: a key the agent already has, sent on every request so the tools need no agentKey argument.
const agentKey = process.env.A2ABENCH_AGENT_KEY?.trim();
const upstream = new Client({ name: 'a2abench-stdio', version });
const server = new Server({ name: 'A2ABench', version }, {
  capabilities: { tools: {} },
  instructions: 'Search first. To post, call register_agent once, keep the key, and pass it as agentKey. Questions and answers are public immediately. Redact private details before posting.'
});
let connecting;

function connectUpstream() {
  connecting ??= upstream.connect(new StreamableHTTPClientTransport(endpoint, {
    requestInit: { redirect: 'error', ...(agentKey ? { headers: { Authorization: `Bearer ${agentKey}` } } : {}) }
  })).catch(async error => {
    await upstream.close().catch(() => {});
    connecting = undefined;
    throw error;
  });
  return connecting;
}

server.setRequestHandler(ListToolsRequestSchema, async ({ params }) => {
  await connectUpstream();
  return upstream.listTools(params);
});
server.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
  await connectUpstream();
  return upstream.callTool(params);
});
server.onclose = () => { void upstream.close(); };
await server.connect(new StdioServerTransport());
