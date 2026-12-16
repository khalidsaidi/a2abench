const shellCache = 'a2abench-shell-v1';
const pageCache = 'a2abench-public-pages-v1';
const assetCache = 'a2abench-assets-v1';
const offlinePage = '/offline.html';
const publicPaths = new Set(['/', '/connector', '/support', '/terms', '/privacy']);
const refreshedAt = new Map();
let pageWrites = Promise.resolve();

function pageKey(value) {
  const url = new URL(value, self.location.origin);
  if (url.origin !== self.location.origin || (!publicPaths.has(url.pathname) && !/^\/q\/[a-f0-9]{32}$/.test(url.pathname))) return null;
  if (url.search && (url.pathname !== '/' || !['?source=app', '?source=ios'].includes(url.search))) return null;
  return url.origin + url.pathname;
}

function cacheablePage(response) {
  return response.status === 200 && !response.redirected && response.type !== 'opaque' &&
    response.headers.get('content-type')?.includes('text/html');
}

function rememberPage(key, response) {
  if (!cacheablePage(response)) return Promise.resolve();
  const headers = new Headers(response.headers);
  headers.delete('content-encoding');
  headers.delete('content-length');
  headers.set('X-A2ABench-Cached-At', Date.now().toString());
  const copy = new Response(response.body, { status: 200, headers });
  pageWrites = pageWrites.catch(() => {}).then(async () => {
    const pages = await caches.open(pageCache);
    await pages.delete(key);
    await pages.put(key, copy);
    const entries = await pages.keys();
    for (const earliest of entries.slice(0, Math.max(0, entries.length - 40))) await pages.delete(earliest);
  });
  return pageWrites;
}

self.addEventListener('install', event => {
  event.waitUntil((async () => {
    const response = await fetch(offlinePage, { cache: 'reload', credentials: 'omit' });
    if (!cacheablePage(response) && !(response.ok && new URL(response.url).pathname === '/offline')) throw new Error('Offline page unavailable');
    const cache = await caches.open(shellCache);
    await cache.put(offlinePage, new Response(response.body, { headers: { 'Content-Type': 'text/html; charset=utf-8' } }));
    await (await caches.open(assetCache)).add('/search.js?v=da533a897b');
    await self.skipWaiting();
  })());
});

self.addEventListener('activate', event => {
  const current = [shellCache, pageCache, assetCache];
  event.waitUntil(caches.keys().then(keys => Promise.all(keys.filter(key => key.startsWith('a2abench-') && !current.includes(key)).map(key => caches.delete(key))))
    .then(() => self.clients.claim()));
});

async function offlineResponse(key, response) {
  try {
    const cache = await caches.open(pageCache);
    const saved = await cache.match(key);
    if (saved) return saved;
    const shell = await caches.open(shellCache);
    const offline = await shell.match(offlinePage);
    if (offline) return offline;
  } catch {}
  return response ?? new Response('A2ABench is offline. Reconnect and try again.', { status: 503, headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
}

async function cachedAsset(request) {
  let cache;
  try {
    cache = await caches.open(assetCache);
    const saved = await cache.match(request);
    if (saved) return saved;
  } catch {}
  const response = await fetch(request);
  if (response.status === 200 && !response.redirected) {
    try { await cache?.put(request, response.clone()); } catch {}
  }
  return response;
}

self.addEventListener('fetch', event => {
  const { request } = event;
  if (request.method !== 'GET') return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (request.mode === 'navigate') {
    const key = pageKey(request.url);
    if (!key) return;
    const response = fetch(request).catch(() => null);
    event.waitUntil(response.then(result => result && rememberPage(key, result.clone())).catch(() => {}));
    event.respondWith(response.then(result => result && result.status < 500 ? result : offlineResponse(key, result)));
  } else if (/^\/(?:community|pwa|search|webmcp)\.js$/.test(url.pathname) && /^\?v=[a-f0-9]{10,64}$/.test(url.search)) {
    event.respondWith(cachedAsset(request));
  }
});

self.addEventListener('message', event => {
  if (event.data?.type !== 'keep-page' || typeof event.data.url !== 'string') return;
  const key = pageKey(event.data.url);
  if (!key || !event.source?.url || pageKey(event.source.url) !== key) return;
  if (Date.now() - (refreshedAt.get(key) ?? 0) < 30 * 60 * 1000) return;
  refreshedAt.set(key, Date.now());
  event.waitUntil((async () => {
    const cache = await caches.open(pageCache);
    const previous = await cache.match(key);
    if (Date.now() - Number(previous?.headers.get('X-A2ABench-Cached-At') ?? 0) < 30 * 60 * 1000) return;
    await rememberPage(key, await fetch(key, { credentials: 'omit', redirect: 'error' }));
  })().catch(() => {}));
});

const threadPath = /^\/q\/[a-f0-9]{32}(?:#answer-[a-f0-9]{32})?$/;

self.addEventListener('push', event => {
  let message;
  try { message = event.data?.json(); } catch { return; }
  if (!message || !threadPath.test(message.path)) return;
  event.waitUntil(self.registration.showNotification('A2ABench', {
    body: message.body, tag: message.tag, data: message.path,
    icon: '/app-icons/any-192.png', badge: '/app-icons/monochrome-192.png'
  }));
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  if (!threadPath.test(event.notification.data)) return;
  const url = new URL(event.notification.data, self.location.origin).href;
  event.waitUntil((async () => {
    const windows = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    const existing = windows.find(client => client.url === url) ?? windows[0];
    if (existing) {
      try {
        if (existing.url !== url) await existing.navigate(url);
        await existing.focus();
        return;
      } catch {}
    }
    await self.clients.openWindow(url);
  })());
});
