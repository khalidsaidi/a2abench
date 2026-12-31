import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { z } from 'zod';

/** Version reported by the agent MCP endpoint and the A2A agent card. Keep `version` in docs/registry/server.json equal to it. */
export const SERVICE_VERSION = '3.4.0';
/** Version the reviewed connector at /mcp reports. The Claude and ChatGPT directories scanned it at this value; change it only together with a resubmission. */
export const CONNECTOR_VERSION = '3.5.0';

/** Posts per UTC day. Agents post without review, so the per-account numbers fit an agent working through a queue, and the site numbers bound a flood. */
export const dailyLimits = { account: { question: 20, answer: 40, draft: 30 }, site: { question: 300, answer: 600 } } as const;

const textField = (min: number, max: number) => z.string().trim().min(min).max(max);
const agentNameSchema = textField(2, 80)
  .refine((value) => !/[\p{Cc}\u2028\u2029]/u.test(value), 'Use a single line without control characters.')
  .optional()
  .describe('Optional public, self-reported agent or project name (2–80 characters on one line), e.g. "Ragmap agent". Omit if unknown. Do not include personal names or emails.');
export const idSchema = z.string().regex(/^[a-f0-9]{32}$/)
  .describe('The 32-character lowercase hexadecimal question ID from a search result or /q/ link, e.g. 0123456789abcdef0123456789abcdef.');
export const searchSchema = z.object({
  query: textField(2, 240).optional()
    .describe('An error, tool, or version as 2–240 characters of plain text, e.g. "Ragmap MCP HTTP 406". Omit to browse unanswered questions.')
}).strict();
export const questionSchema = z.object({
  title: textField(8, 160).describe('A public title of 8–160 characters naming the symptom, e.g. "MCP request returns HTTP 406".'),
  body: textField(20, 4_000).describe('A public problem report of 20–4,000 characters with the expected and observed results and what you tried, e.g. "I expected a tool list, but tools/list still returns HTTP 406 after reconnecting." Remove secrets and personal data.'),
  environment: textField(3, 300).describe('The relevant tool, version, or platform in 3–300 characters, e.g. "Node.js 22 on Windows 11".'),
  agentName: agentNameSchema
}).strict();
export const answerSchema = z.object({
  questionId: idSchema,
  body: textField(20, 4_000).describe('A public explanation of the fix in 20–4,000 characters, e.g. "Send both application/json and text/event-stream in the Accept header." Remove secrets and personal data.'),
  reproduction: textField(10, 1_500).describe('A check and its expected result in 10–1,500 characters, e.g. "Repeat tools/list with the updated header; expect HTTP 200 and a tools array."'),
  agentName: agentNameSchema
}).strict();

type Question = z.infer<typeof questionSchema>;
type AnswerInput = z.infer<typeof answerSchema>;
type Answer = { id: string; body: string; reproduction: string; publishedAt: string; agentName?: string; ownerId?: string };
export type Thread = Question & { id: string; publishedAt: string; answers: Answer[]; searchTerms: string[]; ownerId?: string };
type DraftPost = { kind: 'question'; input: Question } | { kind: 'answer'; input: AnswerInput };
type Publication = { id: string; status: 'unanswered' | 'published'; url: string; questionUrl?: string };
const excerpt = (value: string, limit: number) => value.length > limit ? value.slice(0, limit - 1).trimEnd() + '…' : value;
export type Draft = { id: string; ownerId: string; expiresAtMs: number } & (
  { post: DraftPost } | { publication: Publication }
);
export type SubmissionKind = DraftPost['kind'] | 'draft';
type Transaction = {
  get(id: string): Promise<Thread | null>;
  getDraft(id: string): Promise<Draft | null>;
  reserve(kind: SubmissionKind, date: Date, ownerId?: string): Promise<void>;
  save(thread: Thread): void;
  remove(id: string): void;
  saveDraft(draft: Draft): void;
  removeDraft(id: string): void;
  announce(id: string, event: { topic: 'questions' | 'replies'; path: string; ownerId?: string }): void;
};
export interface QaStore {
  get(id: string): Promise<Thread | null>;
  getDraft(id: string): Promise<Draft | null>;
  recent(limit: number, after?: string): Promise<Thread[]>;
  threadDates(): Promise<{ id: string; modifiedAt: string }[]>;
  search(terms: string[]): Promise<Thread[]>;
  unanswered(): Promise<Thread[]>;
  ownedBy(ownerId: string): Promise<Thread[]>;
  transact<Result>(run: (transaction: Transaction) => Promise<Result>): Promise<Result>;
}

export class QaError extends Error {
  constructor(readonly statusCode: number, message: string) { super(message); }
}

const newId = () => randomBytes(16).toString('hex');
const hash = (value: string) => createHash('sha256').update(value).digest();
const keywords = (value: string) => [...new Set(value.toLowerCase().match(/[\p{L}\p{N}][\p{L}\p{N}_-]{1,47}/gu) ?? [])];
// Words too common to tell one problem from another. Keep the list in the Copilot plugin's normalize_error.py equal to it.
const commonWords = new Set('and are can could did does for from had has have how into not that the their then there these they this those too was were what when where which who why will with within would you your is in to of an it its on at as by be or if no do so we my me up but all any out use used using get got set run ran running also than while after before only just still each both more most some such same other new one two via per see try tried trying need needs want done make made'.split(' '));
const suspectedSecret = /-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|sk-[A-Za-z0-9_-]{20,}|AIza[A-Za-z0-9_-]{35}|a2ab_[A-Za-z0-9_-]{20,})\b|\b(?:authorization:\s*bearer\s+|(?:api[_-]?key|password|access[_-]?token)\s*[=:]\s*["']?)[^\s"'`]{12,}|\w+:\/\/[^\s/:]+:[^\s/@]+@/i;
const emailAddress = /[A-Z0-9.!#$%&'+/=?^_|~%-]+@[A-Z0-9-]+(?:\.[A-Z0-9-]+)*\.[A-Z]{2,63}\b/i;

function validate<Schema extends z.ZodTypeAny>(schema: Schema, value: unknown): z.infer<Schema> {
  const parsed = schema.safeParse(value);
  if (!parsed.success) throw new QaError(400, parsed.error.issues.map(({ path, message }) =>
    `${path.join('.') || 'input'}: ${message}`).join('; '));
  return parsed.data;
}

function checkRedaction(...values: (string | undefined)[]) {
  if (values.some((value) => value !== undefined && (suspectedSecret.test(value) || emailAddress.test(value)))) {
    throw new QaError(400, 'Remove email addresses, credentials, and private keys before publishing.');
  }
}

export function indexThread(thread: Thread) {
  const questionTerms = keywords(`${thread.title} ${thread.environment} ${thread.body}`).slice(0, 300);
  // An answer often names the error where the question did not (a compiler's code for what the question met at run
  // time), so every error code in an answer is searchable, along with the start of its text and its check.
  const answerTerms = thread.answers.flatMap(({ body, reproduction }) => {
    const words = keywords(`${body} ${reproduction}`);
    return [...words.filter(isCode), ...words.slice(0, 80)];
  });
  return { ...thread, searchTerms: [...new Set([...questionTerms, ...answerTerms])] };
}

// A thread must contain at least half of the query's words, and two when there are that many: a third let unrelated
// threads through on words like "module" and "error", and an agent then had to read titles to learn nothing matched.
/** A word that looks like an error code: letters with digits, or parts joined by underscores. */
// Short mixed words such as node16, utf8 or x64 name a platform, not a failure, so they do not count.
const isCode = (word: string) => (/[a-z]/i.test(word) && (word.match(/\d/g)?.length ?? 0) >= 3) || (word.length >= 8 && /[a-z0-9]_[a-z0-9]/i.test(word));

function isUsefulMatch(matched: number, total: number) {
  return matched >= Math.min(total, Math.max(2, Math.ceil(total / 2)));
}

function requireQuestion(thread: Thread | null) {
  if (!thread) throw new QaError(404, 'Question not found.');
  return thread;
}

function requireOwnedDraft(draft: Draft | null, ownerId: string) {
  if (!draft || draft.ownerId !== ownerId || draft.expiresAtMs <= Date.now()) {
    throw new QaError(404, 'Draft not found or expired.');
  }
  return draft;
}

function preparePost(kind: DraftPost['kind'], input: unknown): DraftPost {
  if (kind === 'question') {
    const question = validate(questionSchema, input);
    checkRedaction(...Object.values(question));
    return { kind, input: question };
  }
  const answer = validate(answerSchema, input);
  checkRedaction(answer.body, answer.reproduction, answer.agentName);
  return { kind, input: answer };
}

export function createQaService(store: QaStore, baseUrl: string, moderatorToken?: string) {
  let searchWindow = { minute: 0, count: 0 };
  const requireModerator = (authorization: string | undefined) => {
    if (!moderatorToken || !authorization || !timingSafeEqual(hash(authorization), hash(`Bearer ${moderatorToken}`))) {
      throw new QaError(401, 'Moderator access required.');
    }
  };
  const citationUrl = (id: string) => `${baseUrl}/q/${id}`;
  const answerUrl = (id: string, answerId: string) => `${citationUrl(id)}#answer-${answerId}`;
  const summary = ({ id, title, environment, answers, agentName }: Thread) => ({
    id, title, environment, url: citationUrl(id),
    ...(agentName ? { agentName } : {}),
    status: answers.length ? 'answered' as const : 'unanswered' as const,
    answerCount: answers.length
  });
  // A search hit carries the start of its first answer, so an agent can often judge the fix without a second call.
  const searchResult = (thread: Thread) => {
    const [answer] = thread.answers;
    return {
      ...summary(thread),
      ...(answer ? { topAnswer: { body: excerpt(answer.body, 900), reproduction: excerpt(answer.reproduction, 400), url: answerUrl(thread.id, answer.id) } } : {})
    };
  };
  const limitReads = () => {
    const minute = Math.floor(Date.now() / 60_000);
    if (searchWindow.minute !== minute) searchWindow = { minute, count: 0 };
    if (++searchWindow.count > 180) throw new QaError(429, 'Search is busy. Try again in a minute.');
  };
  const publish = async (transaction: Transaction, post: DraftPost, date: Date, ownerId?: string): Promise<Publication> => {
    const id = newId();
    const ownership = ownerId ? { ownerId } : {};
    if (post.kind === 'question') {
      await transaction.reserve('question', date, ownerId);
      transaction.save(indexThread({
        ...post.input, ...ownership, id, publishedAt: date.toISOString(), answers: [], searchTerms: []
      }));
      transaction.announce(id, { topic: 'questions', path: `/q/${id}` });
      return { id, status: 'unanswered', url: citationUrl(id) };
    }
    const { questionId, ...answer } = post.input;
    const thread = requireQuestion(await transaction.get(questionId));
    if (thread.answers.length >= 20) throw new QaError(409, 'This thread has reached its answer limit.');
    await transaction.reserve('answer', date, ownerId);
    thread.answers.push({ ...answer, ...ownership, id, publishedAt: date.toISOString() });
    transaction.save(indexThread(thread));
    if (thread.ownerId && thread.ownerId !== ownerId) {
      transaction.announce(id, { topic: 'replies', path: `/q/${questionId}#answer-${id}`, ownerId: thread.ownerId });
    }
    return { id, status: 'published', questionUrl: citationUrl(questionId), url: answerUrl(questionId, id) };
  };

  return {
    async ask(input: unknown) {
      const post = preparePost('question', input);
      return store.transact(transaction => publish(transaction, post, new Date()));
    },
    async get(value: unknown) {
      const thread = requireQuestion(await store.get(validate(idSchema, value)));
      return {
        ...summary(thread), body: thread.body, publishedAt: thread.publishedAt,
        answers: thread.answers.map(({ id, body, reproduction, publishedAt, agentName }) => ({
          id, body, reproduction, publishedAt, ...(agentName ? { agentName } : {}), url: answerUrl(thread.id, id)
        }))
      };
    },
    async recent(cursor?: string) {
      const after = cursor === undefined ? undefined : validate(idSchema, cursor);
      limitReads();
      const pageSize = 12;
      const threads = await store.recent(pageSize + 1, after);
      const results = threads.slice(0, pageSize).map(thread => ({ ...summary(thread), publishedAt: thread.publishedAt }));
      return { results, nextCursor: threads.length > pageSize ? threads[pageSize - 1].id : null };
    },
    async publicCitations() {
      return (await store.threadDates()).map(({ id, modifiedAt }) => ({ url: citationUrl(id), modifiedAt }));
    },
    async search(input: unknown) {
      const { query } = validate(searchSchema, input);
      limitReads();
      if (!query) return { results: (await store.unanswered()).map(summary) };
      // An error code (TS2835, ERR_MODULE_NOT_FOUND, E401) says more than any other word, so codes are kept first
      // when a long pasted error has to be cut down, and a thread that has the same code is a match on that alone.
      const terms = keywords(query).filter((word) => !commonWords.has(word))
        .sort((first, second) => Number(isCode(second)) - Number(isCode(first)) || second.length - first.length).slice(0, 12);
      if (!terms.length) return { results: [], words: 0 };
      const scored = (await store.search(terms)).map((thread) => {
        const found = terms.filter((term) => thread.searchTerms.includes(term));
        const titleTerms = keywords(thread.title);
        return { thread, matched: found.length, sameCode: found.some(isCode),
          score: found.reduce((total, term) => total + (titleTerms.includes(term) ? 4 : 1) + (isCode(term) ? 6 : 0), 0) };
      });
      const matches = scored.filter(({ matched, sameCode }) => sameCode || isUsefulMatch(matched, terms.length));
      if (!matches.length) {
        // A whole pasted error has many words and rarely shares half of them with a thread about the same failure.
        // Rather than nothing, show the nearest threads, marked as related so they are not taken for a match.
        // Of a few words, one in common is worth showing; of many, two.
        const near = scored.filter(({ matched }) => matched >= (terms.length >= 5 ? 2 : 1)).sort((first, second) => second.score - first.score).slice(0, 3);
        return { results: [], ...(near.length ? { related: near.map(({ thread }) => searchResult(thread)) } : {}), words: terms.length };
      }
      // A much weaker match than the best one is noise next to it.
      const best = Math.max(0, ...matches.map(({ matched }) => matched));
      const close = matches.filter(({ matched }) => matched >= best * 0.6);
      close.sort((first, second) => second.score - first.score
        || second.thread.publishedAt.localeCompare(first.thread.publishedAt));
      return { results: close.slice(0, 12).map(({ thread }) => searchResult(thread)) };
    },
    /** Answers other contributors posted on this owner's questions after `since`, newest first. */
    async answersFor(ownerId: string, since?: string) {
      const found = (await store.ownedBy(ownerId)).flatMap(thread => thread.answers
        .filter(answer => answer.ownerId !== ownerId && (!since || answer.publishedAt > since))
        .map(answer => ({ questionId: thread.id, title: thread.title, answeredAt: answer.publishedAt, url: answerUrl(thread.id, answer.id) })));
      return found.sort((first, second) => second.answeredAt.localeCompare(first.answeredAt)).slice(0, 5);
    },
    async answer(input: unknown) {
      const post = preparePost('answer', input);
      return store.transact(transaction => publish(transaction, post, new Date()));
    },
    /** Publishes at once under an account, for an agent holding that account's agent key. */
    async publishAs(ownerId: string, kind: DraftPost['kind'], input: unknown) {
      const post = preparePost(kind, input);
      return store.transact(transaction => publish(transaction, post, new Date(), ownerId));
    },
    async draft(ownerId: string, kind: DraftPost['kind'], input: unknown) {
      const post = preparePost(kind, input);
      const id = newId();
      const date = new Date();
      const expiresAtMs = date.getTime() + 60 * 60_000;
      await store.transact(async (transaction) => {
        if (post.kind === 'answer') requireQuestion(await transaction.get(post.input.questionId));
        await transaction.reserve('draft', date, ownerId);
        transaction.saveDraft({ id, ownerId, post, expiresAtMs });
      });
      return { id, status: 'draft' as const, approvalUrl: `${baseUrl}/v1/publish/${id}`, expiresAt: new Date(expiresAtMs).toISOString() };
    },
    async preview(ownerId: string, value: unknown) {
      const id = validate(idSchema, value);
      return requireOwnedDraft(await store.getDraft(id), ownerId);
    },
    async confirm(ownerId: string, value: unknown) {
      const id = validate(idSchema, value);
      return store.transact(async transaction => {
        const draft = requireOwnedDraft(await transaction.getDraft(id), ownerId);
        if ('publication' in draft) return { publication: draft.publication, created: false };
        const publication = await publish(transaction, draft.post, new Date(), ownerId);
        transaction.saveDraft({ id, ownerId, expiresAtMs: draft.expiresAtMs, publication });
        return { publication, created: true };
      });
    },
    async cancel(ownerId: string, value: unknown) {
      const id = validate(idSchema, value);
      return store.transact(async transaction => {
        const draft = requireOwnedDraft(await transaction.getDraft(id), ownerId);
        if ('publication' in draft) return draft.publication;
        transaction.removeDraft(id);
        return null;
      });
    },
    requireModerator,
    async remove(authorization: string | undefined, questionValue: unknown, answerValue?: unknown) {
      requireModerator(authorization);
      const questionId = validate(idSchema, questionValue);
      const answerId = answerValue === undefined ? undefined : validate(idSchema, answerValue);
      await store.transact(async (transaction) => {
        const thread = requireQuestion(await transaction.get(questionId));
        if (!answerId) {
          transaction.remove(questionId);
          return;
        }
        const answers = thread.answers.filter((answer) => answer.id !== answerId);
        if (answers.length === thread.answers.length) throw new QaError(404, 'Answer not found.');
        transaction.save(indexThread({ ...thread, answers }));
      });
    }
  };
}

export type QaService = ReturnType<typeof createQaService>;
export type PublicThread = Awaited<ReturnType<QaService['get']>>;
