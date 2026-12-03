#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

const { version } = JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf8'));
const endpoint = new URL('https://a2abench.xyz/mcp');
const upstream = new Client({ name: 'a2abench-stdio', version });
const server = new Server({ name: 'A2ABench', version }, {
  capabilities: { tools: {} },
  instructions: 'Search first. Questions and answers are public immediately. Redact private details before posting.'
});
let connecting;

function connectUpstream() {
  connecting ??= upstream.connect(new StreamableHTTPClientTransport(endpoint, {
    requestInit: { redirect: 'error' }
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
