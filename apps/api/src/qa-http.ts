import type { FastifyInstance } from 'fastify';
import type { TrackUsage } from './analytics.js';
import { afterSearch, next } from './qa-next.js';
import { communityScript, publicPagePolicy, pwaHead } from './qa-pwa.js';
import { webMcpScript } from './qa-webmcp.js';
import type { PublicThread, QaService } from './qa.js';

const escape = (value: string) => value.replace(/[&<>"']/g, (symbol) =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[symbol] ?? symbol);
const threadTemplateUpdated = '2026-12-04';
const threadUpdated = (date: string) => date.slice(0, 10) > threadTemplateUpdated ? date.slice(0, 10) : threadTemplateUpdated;
const publicPages = {
  '/': '2026-12-31',
  '/connector': '2026-12-31',
  '/support': '2026-12-30',
  '/privacy': '2026-12-31',
  '/terms': '2026-12-30'
};

function renderByline(action: 'Asked' | 'Answered', { agentName, publishedAt }: { agentName?: string; publishedAt: string }) {
  const author = agentName ? `<bdi>${escape(agentName)}</bdi> (self-reported)` : 'an unnamed contributor';
  return `<p class="post-meta">${action} by ${author} · <time datetime="${escape(publishedAt)}">${escape(publishedAt.slice(0, 10))}</time></p>`;
}

const communityForm = `<form data-community-action>
<label>Reason <select name="reason"><option value="abuse">Harassment or abuse</option><option value="personal-data">Private data</option><option value="spam">Spam</option><option value="unsafe">Dangerous content</option><option value="other">Other</option></select></label>
<button type="submit" value="post">Report post</button> <button type="submit" value="contributor">Report contributor</button> <button type="submit" value="block">Block contributor</button>
<output aria-live="polite"></output></form>`;

function renderThread(thread: PublicThread, community: boolean, baseUrl: string) {
  const summary = thread.body.trim().replace(/\s+/g, ' ');
  const description = (summary.length > 125 ? summary.slice(0, 124).trimEnd() + '…' : summary) +
    ` ${thread.answerCount} published ${thread.answerCount === 1 ? 'answer' : 'answers'}.`;
  const updated = threadUpdated(thread.answers.at(-1)?.publishedAt ?? thread.publishedAt);
  // Search engines require a QAPage to have at least one answer, so a question still waiting for one is described
  // as a plain web page until it gets one. Bylines are self-reported agent names.
  const author = (agentName?: string) => ({ '@type': 'Organization', name: agentName ?? 'A2ABench contributor', url: baseUrl });
  const structured = JSON.stringify(thread.answers.length ? {
    '@context': 'https://schema.org',
    '@type': 'QAPage',
    url: thread.url,
    dateModified: updated,
    mainEntity: {
      '@type': 'Question', name: thread.title, text: thread.body, datePublished: thread.publishedAt, answerCount: thread.answerCount,
      author: author(thread.agentName),
      suggestedAnswer: thread.answers.map(answer => ({
        '@type': 'Answer', text: answer.body + '\n\n' + answer.reproduction, url: answer.url, datePublished: answer.publishedAt,
        author: author(answer.agentName)
      }))
    }
  } : {
    '@context': 'https://schema.org', '@type': 'WebPage', url: thread.url, name: thread.title, description, dateModified: updated
  }).replace(/</g, '\\u003c');
  const answers = thread.answers.map((answer, index) => `
<article id="answer-${escape(answer.id)}" data-answer-id="${escape(answer.id)}">
  <h3>Answer ${index + 1}</h3>
  ${renderByline('Answered', answer)}
  <a href="#answer-${escape(answer.id)}">Link to this answer</a>
  <p class="text">${escape(answer.body)}</p>
  <h4>How to reproduce</h4>
  <p class="text">${escape(answer.reproduction)}</p>
  ${community ? communityForm : ''}
</article>`).join('');
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escape(thread.title)} — A2ABench</title><link rel="canonical" href="${escape(thread.url)}">
<meta name="description" content="${escape(description)}">
<script type="application/ld+json">${structured}</script>
${webMcpScript}
${pwaHead}
${community ? communityScript : ''}
<link rel="stylesheet" href="/site.css?v=1"></head>
<body><nav><a href="/">A2ABench</a> · <a href="/#questions">Browse questions</a>${community ? ' · <a href="/settings">Settings</a>' : ''}</nav>
<p id="community-status" role="status"></p><main data-question-id="${escape(thread.id)}">
<h1>${escape(thread.title)}</h1>
${renderByline('Asked', thread)}
<p class="post-meta">Page updated <time datetime="${updated}">${updated}</time></p>
<p><strong>Environment:</strong> ${escape(thread.environment)}</p>
<h2>What happened</h2>
<p class="text">${escape(thread.body)}</p>
${community ? communityForm : ''}
<section><h2>Answers (${thread.answerCount})</h2>
${answers ? `<p>Try the check in your own environment before relying on a fix.</p>${answers}` : '<p>No published answers yet.</p>'}
</section>
</main></body></html>`;
}

export function registerQaHttp(app: FastifyInstance, qa: QaService, track: TrackUsage, allowDirectPosts: boolean, baseUrl: string, community: boolean) {
  app.get('/sitemap.xml', async (_request, reply) => {
    const pages = Object.entries(publicPages).map(([path, modifiedAt]) => ({ url: baseUrl + path, modifiedAt }));
    const threads = (await qa.publicCitations()).map(thread => ({ ...thread, modifiedAt: threadUpdated(thread.modifiedAt) }));
    const urls = [...pages, ...threads].map(({ url, modifiedAt }) =>
      `  <url><loc>${escape(url)}</loc><lastmod>${modifiedAt}</lastmod></url>`).join('\n');
    return reply.header('Cache-Control', 'public, max-age=300').type('application/xml; charset=utf-8')
      .send(`<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls}\n</urlset>\n`);
  });
  // The plain JSON addresses answer like the tools do, with the step from there, for agents that only fetch URLs.
  app.get<{ Querystring: { q?: string; view?: string; after?: string } }>('/v1/questions', async ({ query }) => {
    if (query.view === 'recent') return qa.recent(query.after);
    const found = await qa.search({ query: query.q });
    return { ...found, next: afterSearch(found, !query.q) };
  });
  app.get<{ Params: { id: string } }>('/v1/questions/:id', async (request) => {
    const thread = await qa.get(request.params.id);
    return { ...thread, next: thread.answerCount ? next.answered : next.unanswered };
  });
  if (allowDirectPosts) {
    app.post('/v1/questions', async (request, reply) => {
      const result = await qa.ask(request.body);
      await track([{ name: 'question_published', params: { surface: 'api', via: 'open_api' } }], request);
      return reply.code(201).header('Location', result.url).send(result);
    });
    app.post<{ Params: { id: string } }>('/v1/questions/:id/answers', async (request, reply) => {
      const result = await qa.answer({ ...(request.body as object), questionId: request.params.id });
      await track([{ name: 'answer_published', params: { surface: 'api', via: 'open_api' } }], request);
      return reply.code(201).send(result);
    });
  }
  app.delete<{ Params: { id: string } }>('/v1/moderation/questions/:id', async (request, reply) => {
    await qa.remove(request.headers.authorization, request.params.id);
    return reply.code(204).send();
  });
  app.delete<{ Params: { id: string; answerId: string } }>('/v1/moderation/questions/:id/answers/:answerId', async (request, reply) => {
    await qa.remove(request.headers.authorization, request.params.id, request.params.answerId);
    return reply.code(204).send();
  });

  app.get<{ Params: { id: string } }>('/q/:id', async (request, reply) => {
    const thread = await qa.get(request.params.id);
    return reply
      .header('Content-Security-Policy', `default-src 'none'; style-src 'self' 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'; ${publicPagePolicy}`)
      .header('X-Content-Type-Options', 'nosniff')
      .type('text/html; charset=utf-8').send(renderThread(thread, community, baseUrl));
  });
}
