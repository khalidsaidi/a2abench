const deletion = document.querySelector('#delete-account');
const signIn = document.querySelector('#deletion-sign-in');
const statusLine = document.querySelector('#deletion-status');

async function removeDeviceData() {
  // iOS app: remove this device's Apple Push Notification service token from A2ABench as well.
  const push = window.AppShell?.push;
  let device = null;
  try { device = JSON.parse(localStorage.getItem('a2abench-push-apns') ?? 'null'); } catch {}
  const removeDevice = async () => {
    if (!push?.supported) return;
    device = await push.current().catch(() => null) ?? device;
    if (device?.token) await fetch('/api/push', { method: 'DELETE', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ apns: device }) });
    await push.disable();
  };
  try { localStorage.clear(); sessionStorage.clear(); } catch {}
  const removeSubscription = async () => {
    const registration = await navigator.serviceWorker.getRegistration();
    const subscription = await registration?.pushManager?.getSubscription();
    await subscription?.unsubscribe();
  };
  const clearOfflinePages = async () => {
    await Promise.all((await caches.keys()).filter(name => name.startsWith('a2abench-')).map(name => caches.delete(name)));
  };
  await Promise.allSettled([removeSubscription(), clearOfflinePages(), removeDevice()]);
  for (const part of document.cookie.split(';')) {
    const name = part.split('=', 1)[0].trim();
    if (name) document.cookie = `${name}=; Max-Age=0; Path=/; Secure`;
  }
}

deletion.addEventListener('submit', async event => {
  event.preventDefault();
  const button = event.submitter;
  button.disabled = true;
  try {
    const response = await fetch('/api/account', { method: 'DELETE', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ confirmation: new FormData(deletion).get('confirmation') }) });
    if (response.status === 401) {
      signIn.hidden = false;
      deletion.hidden = true;
    }
    if (!response.ok) throw new Error((await response.json()).error);
    await removeDeviceData();
    deletion.hidden = true;
    statusLine.textContent = 'Your A2ABench account was deleted. You are signed out.';
  } catch (error) { statusLine.textContent = error.message; }
  finally { button.disabled = false; }
});

fetch('/api/community').then(response => response.ok ? response.json() : null).then(state => {
  if (!state?.signedIn) return;
  deletion.hidden = false;
  signIn.hidden = true;
}).catch(() => { statusLine.textContent = 'Connect to the internet to delete your account.'; });
