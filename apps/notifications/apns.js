// Sends alert notifications through Apple Push Notification service (APNs) with token-based auth.
// Dependency-free: Node's http2 and crypto only.
//
// Environment:
//   APNS_TEAM_ID      Apple Developer Team ID (10 characters)
//   APNS_KEY_ID       Key ID of the APNs auth key (.p8) created in the Apple Developer account
//   APNS_PRIVATE_KEY  Contents of that .p8 file (PEM; "\n" escapes are accepted)
const crypto = require('node:crypto');
const http2 = require('node:http2');

const HOSTS = { production: 'https://api.push.apple.com', development: 'https://api.sandbox.push.apple.com' };
const TOKEN_TTL_MS = 50 * 60 * 1000; // Apple rejects provider tokens older than 60 minutes
let cachedJwt = null;

function settings() {
  const teamId = process.env.APNS_TEAM_ID;
  const keyId = process.env.APNS_KEY_ID;
  const privateKey = (process.env.APNS_PRIVATE_KEY || '').replace(/\\n/g, '\n');
  return teamId && keyId && privateKey ? { teamId, keyId, privateKey } : null;
}

function apnsConfigured() {
  return settings() !== null;
}

function isApnsToken(value) {
  return typeof value === 'string' && /^[0-9a-f]{64,200}$/i.test(value);
}

function providerToken(now = Date.now()) {
  const s = settings();
  if (!s) throw new Error('APNs is not configured');
  if (cachedJwt && cachedJwt.keyId === s.keyId && now - cachedJwt.issuedAt < TOKEN_TTL_MS) return cachedJwt.value;
  const encode = (obj) => Buffer.from(JSON.stringify(obj)).toString('base64url');
  const unsigned = `${encode({ alg: 'ES256', kid: s.keyId })}.${encode({ iss: s.teamId, iat: Math.floor(now / 1000) })}`;
  const signature = crypto.sign('sha256', Buffer.from(unsigned), { key: s.privateKey, dsaEncoding: 'ieee-p1363' }).toString('base64url');
  cachedJwt = { value: `${unsigned}.${signature}`, issuedAt: now, keyId: s.keyId };
  return cachedJwt.value;
}

/**
 * device:  { token, bundleId, environment: 'production' | 'development' }
 * message: { title, body, url?, tag? }
 * Resolves { ok, status, reason, gone }. `gone` means the token is dead and the record should be deleted.
 */
function sendApns(device, message) {
  return new Promise((resolve) => {
    let jwt;
    try {
      jwt = providerToken();
    } catch (error) {
      resolve({ ok: false, status: 0, reason: error.message, gone: false });
      return;
    }
    const aps = { alert: { title: message.title, body: message.body }, sound: 'default' };
    if (message.tag) aps['thread-id'] = String(message.tag);
    const payload = JSON.stringify({ aps, url: message.url || '/' });

    const session = http2.connect(HOSTS[device.environment === 'development' ? 'development' : 'production']);
    let settled = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      session.close();
      resolve(result);
    };
    session.on('error', (error) => finish({ ok: false, status: 0, reason: error.message, gone: false }));
    const request = session.request({
      ':method': 'POST',
      ':path': `/3/device/${device.token}`,
      authorization: `bearer ${jwt}`,
      'apns-topic': device.bundleId,
      'apns-push-type': 'alert',
      'apns-priority': '10',
      'apns-expiration': String(Math.floor(Date.now() / 1000) + 24 * 60 * 60),
      ...(message.tag ? { 'apns-collapse-id': String(message.tag).slice(0, 64) } : {}),
      'content-type': 'application/json',
      'content-length': Buffer.byteLength(payload)
    });
    let status = 0;
    let body = '';
    request.setEncoding('utf8');
    request.setTimeout(15000, () => { request.close(http2.constants.NGHTTP2_CANCEL); finish({ ok: false, status: 0, reason: 'timeout', gone: false }); });
    request.on('response', (headers) => { status = Number(headers[':status']); });
    request.on('data', (chunk) => { body += chunk; });
    request.on('error', (error) => finish({ ok: false, status, reason: error.message, gone: false }));
    request.on('end', () => {
      let reason = '';
      try { reason = body ? JSON.parse(body).reason || '' : ''; } catch { reason = body.slice(0, 120); }
      // 410 Unregistered, or a token that can never work for this app.
      const gone = status === 410 || (status === 400 && (reason === 'BadDeviceToken' || reason === 'DeviceTokenNotForTopic'));
      if (status === 403 && reason === 'ExpiredProviderToken') cachedJwt = null;
      finish({ ok: status === 200, status, reason, gone });
    });
    request.end(payload);
  });
}

module.exports = { apnsConfigured, isApnsToken, sendApns };
