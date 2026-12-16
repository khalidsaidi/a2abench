const { initializeApp } = require('firebase-admin/app');
const { getFirestore, FieldPath } = require('firebase-admin/firestore');
const { defineSecret, defineString } = require('firebase-functions/params');
const { onDocumentCreated } = require('firebase-functions/v2/firestore');
const webPush = require('web-push');
const { isApnsToken, sendApns } = require('./apns');

initializeApp();
const privateKey = defineSecret('A2ABENCH_PUSH_PRIVATE_KEY');
const publicKey = defineString('A2ABENCH_PUSH_PUBLIC_KEY');
// apns.js reads these three from the environment.
const apnsKey = defineSecret('APNS_PRIVATE_KEY');
defineString('APNS_TEAM_ID');
defineString('APNS_KEY_ID');
const iosBundleId = 'com.a2abench.app';
const pathPattern = /^\/q\/[a-f0-9]{32}(?:#answer-[a-f0-9]{32})?$/;
const fcmEndpoint = /^https:\/\/fcm\.googleapis\.com\/fcm\/send\/[A-Za-z0-9_:-]+$/;

const pushEvent = namespace => onDocumentCreated({
  document: `${namespace}_push_events/{eventId}`, region: 'us-central1', secrets: [privateKey, apnsKey],
  timeoutSeconds: 60, maxInstances: 2, concurrency: 5,
  serviceAccount: 'a2abench-runtime@a2abench-fixes-261128.iam.gserviceaccount.com'
}, async event => {
  const eventRef = event.data?.ref;
  const { eventId } = event.params;
  if (!eventRef) return;
  const db = getFirestore();
  const publication = await db.runTransaction(async transaction => {
    const snapshot = await transaction.get(eventRef);
    if (!snapshot.exists || snapshot.get('processing')) return null;
    transaction.update(eventRef, { processing: true });
    return snapshot.data();
  });
  if (!publication) return;
  try {
    const { topic, ownerId, path } = publication;
    if (!pathPattern.test(path) || !['questions', 'replies'].includes(topic) ||
        (topic === 'replies' && !/^[a-f0-9]{64}$/.test(ownerId))) return;
    const [questionId, answerId] = path.split(/[/#]/).slice(2);
    const post = await db.collection(`${namespace}_threads`).doc(questionId).get();
    if (!post.exists || (answerId && !post.get('answers')?.some(answer => `answer-${answer.id}` === answerId))) return;
    const subscriptions = db.collection(`${namespace}_push`);
    const audience = topic === 'questions' ? subscriptions.where('topics', 'array-contains', topic) : subscriptions.where('ownerId', '==', ownerId);
    const query = audience.orderBy(FieldPath.documentId()).limit(50);
    const payload = JSON.stringify({ tag: eventId, path, title: 'A2ABench',
      body: topic === 'questions' ? 'A new coding question was posted.' : 'Your question has a new answer.' });
    const { title, body, tag } = JSON.parse(payload);
    let cursor;
    for (;;) {
      const page = await (cursor ? query.startAfter(cursor) : query).get();
      for (let start = 0; start < page.size; start += 10) {
        await Promise.all(page.docs.slice(start, start + 10).map(async doc => {
          const { endpoint, p256dh, auth, topics, apns } = doc.data();
          if (apns && topics?.includes(topic)) {
            if (apns.bundleId !== iosBundleId || !isApnsToken(apns.token)) return;
            const result = await sendApns(apns, { title, body, url: path, tag });
            if (result.gone) await doc.ref.delete();
            else if (!result.ok) console.warn('APNs delivery failed', { status: result.status || 'unavailable', reason: result.reason });
            return;
          }
          if (!topics?.includes(topic) || !fcmEndpoint.test(endpoint)) return;
          try {
            await webPush.sendNotification({ endpoint, keys: { p256dh, auth } }, payload, {
              vapidDetails: { subject: 'mailto:khalidsaidi66@gmail.com', publicKey: publicKey.value(), privateKey: privateKey.value() },
              TTL: 3600, timeout: 5000
            });
          } catch (error) {
            if ([404, 410].includes(error.statusCode)) await doc.ref.delete();
            else console.warn('Web push delivery failed', { status: error.statusCode ?? 'unavailable' });
          }
        }));
      }
      if (page.size < 50) break;
      cursor = page.docs.at(-1);
    }
  } finally { await eventRef.delete(); }
});

exports.sendA2ABenchPush = pushEvent('qa');
