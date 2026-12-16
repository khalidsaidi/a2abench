import { createHash } from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';
import type { Firestore } from 'firebase-admin/firestore';
import { z } from 'zod';
import type { QaIdentity } from './qa-identity.js';
import { QaError } from './qa.js';

const publicKeyPattern = /^[A-Za-z0-9_-]{87}$/;
const string64 = (length: number) => z.string().length(length).regex(/^[A-Za-z0-9_-]+$/);
const subscriptionInput = z.object({
  endpoint: z.string().url().max(1024),
  keys: z.object({ p256dh: string64(87), auth: string64(22) }).strict(),
  topics: z.array(z.enum(['questions', 'replies'])).min(1).max(2)
}).strict();
const apnsInput = z.object({
  apns: z.object({
    token: z.string().regex(/^[0-9a-f]{64,200}$/i).transform(token => token.toLowerCase()),
    bundleId: z.literal('com.a2abench.app'),
    environment: z.enum(['production', 'development'])
  }).strict(),
  topics: subscriptionInput.shape.topics
}).strict();
const apnsId = (token: string) => createHash('sha256').update(`apns:${token}`).digest('hex');

function endpointId(value: string) {
  const endpoint = new URL(value);
  if (endpoint.origin !== 'https://fcm.googleapis.com' || endpoint.username || endpoint.password || endpoint.search || endpoint.hash ||
      !/^\/fcm\/send\/[A-Za-z0-9_:-]+$/.test(endpoint.pathname)) throw new QaError(400, 'This browser’s push service is not supported. Use Chrome.');
  return createHash('sha256').update(value).digest('hex');
}

export function registerQaPush(app: FastifyInstance, db: Firestore, namespace: string, identity: QaIdentity, baseUrl: string, publicKey: string, apnsEnabled = false) {
  if (!publicKeyPattern.test(publicKey)) throw new Error('Invalid QA_PUSH_PUBLIC_KEY.');
  const subscriptions = db.collection(`${namespace}_push`);
  const accounts = db.collection(`${namespace}_accounts`);
  const budgets = db.collection(`${namespace}_budgets`);
  const sameOrigin = (request: FastifyRequest) => {
    if (request.headers.origin !== baseUrl || request.headers['content-type']?.split(';')[0].trim() !== 'application/json') {
      throw new QaError(403, 'Manage notifications on the A2ABench website.');
    }
  };

  app.get('/api/push', async request => ({ publicKey, apns: apnsEnabled, signedIn: !!await identity.session(request.headers.cookie) }));

  app.put('/api/push', async (request, reply) => {
    sameOrigin(request);
    const device = apnsInput.safeParse(request.body);
    const parsed = subscriptionInput.safeParse(request.body);
    if (!parsed.success && !device.success) throw new QaError(400, 'Invalid notification subscription.');
    if (device.success && !apnsEnabled) throw new QaError(503, 'Notifications are not available in the iOS app yet.');
    const { topics } = device.success ? device.data : parsed.data!;
    const record = device.success ? { apns: device.data.apns } : { endpoint: parsed.data!.endpoint, ...parsed.data!.keys };
    const ref = subscriptions.doc(device.success ? apnsId(device.data.apns.token) : endpointId(parsed.data!.endpoint));
    const session = await identity.session(request.headers.cookie);
    if (topics.includes('replies') && !session) throw new QaError(401, 'Sign in to get replies to your questions.');
    await db.runTransaction(async transaction => {
      if (session && (await transaction.get(accounts.doc(session.ownerId))).get('deleting')) throw new QaError(409, 'Account deletion is in progress.');
      const existing = await transaction.get(ref);
      if (existing.exists && 'auth' in record && existing.get('auth') !== record.auth) throw new QaError(403, 'Notification subscription does not match this device.');
      if (!existing.exists) {
        const now = new Date();
        const daily = budgets.doc(`push-${now.toISOString().slice(0, 10)}`);
        const count = Number((await transaction.get(daily)).get('count') ?? 0);
        if (count >= 100) throw new QaError(429, 'The daily limit for new notification subscriptions has been reached.');
        transaction.set(daily, { count: count + 1, expiresAt: new Date(now.getTime() + 172_800_000) });
      }
      transaction.set(ref, { ...record, topics: [...new Set(topics)], ownerId: session?.ownerId ?? null });
    });
    return reply.code(204).send();
  });

  app.delete('/api/push', async (request, reply) => {
    sameOrigin(request);
    // An APNs device token is known only to the device, so presenting it is the proof a web subscription gives with `auth`.
    const device = apnsInput.pick({ apns: true }).safeParse(request.body);
    if (device.success) {
      await subscriptions.doc(apnsId(device.data.apns.token)).delete();
      return reply.code(204).send();
    }
    const parsed = subscriptionInput.pick({ endpoint: true }).extend({ auth: string64(22) }).safeParse(request.body);
    if (!parsed.success) throw new QaError(400, 'Invalid notification subscription.');
    const ref = subscriptions.doc(endpointId(parsed.data.endpoint));
    await db.runTransaction(async transaction => {
      const existing = await transaction.get(ref);
      if (existing.exists && existing.get('auth') === parsed.data.auth) transaction.delete(ref);
    });
    return reply.code(204).send();
  });
}
