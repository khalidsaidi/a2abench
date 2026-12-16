(() => {
  const form = document.querySelector('#push-settings');
  if (!form || document.documentElement.classList.contains('app-shell-ios') || !('PushManager' in window) || !('Notification' in window) || !('serviceWorker' in navigator)) return;
  const statusLine = form.querySelector('[role="status"]');
  const preference = 'a2abench-push-topics';
  const button = form.querySelector('button');
  let config;

  async function write(method, body) {
    const response = await fetch('/api/push', { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    if (!response.ok) throw new Error((await response.json()).error ?? 'Could not save notifications.');
  }

  form.addEventListener('submit', async event => {
    event.preventDefault();
    const topics = new FormData(form).getAll('topics');
    button.disabled = true;
    try {
      if (topics.length && await Notification.requestPermission() !== 'granted') throw new Error('Allow notifications in Chrome and try again.');
      const registration = await navigator.serviceWorker.getRegistration();
      if (!registration?.active) throw new Error('Reload the page before changing notifications.');
      let subscription = await registration.pushManager.getSubscription();
      if (!topics.length) {
        if (subscription) {
          await write('DELETE', { endpoint: subscription.endpoint, auth: subscription.toJSON().keys.auth });
          await subscription.unsubscribe();
        }
      } else {
        subscription ??= await registration.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: config.publicKey });
        const { endpoint, keys } = subscription.toJSON();
        await write('PUT', { endpoint, keys, topics });
      }
      try { localStorage.setItem(preference, JSON.stringify(topics)); } catch {}
      statusLine.textContent = topics.length ? 'Notifications saved for this device.' : 'Notifications turned off for this device.';
    } catch (error) { statusLine.textContent = error.message; }
    finally { button.disabled = false; }
  });

  const settings = fetch('/api/push').then(response => response.ok ? response.json() : null);
  Promise.all([settings, navigator.serviceWorker.ready]).then(([state]) => {
    if (!state?.publicKey) return;
    config = state;
    let saved = [];
    try { saved = JSON.parse(localStorage.getItem(preference) ?? '[]'); } catch {}
    for (const box of form.querySelectorAll('input')) {
      box.disabled = box.value === 'replies' && !state.signedIn;
      box.checked = !box.disabled && Array.isArray(saved) && saved.includes(box.value);
    }
    form.hidden = false;
  }).catch(() => {});
})();

// iOS app: the shell delivers through Apple Push Notification service instead of a service worker.
(() => {
  const form = document.querySelector('#push-settings');
  if (!form || !document.documentElement.classList.contains('app-shell-ios')) return;
  const statusLine = form.querySelector('[role="status"]');
  const preference = 'a2abench-push-topics';
  const registered = 'a2abench-push-apns';
  const button = form.querySelector('button');

  async function write(method, body) {
    const response = await fetch('/api/push', { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    if (!response.ok) throw new Error((await response.json().catch(() => ({}))).error ?? 'Could not save notifications.');
  }
  function read(key) {
    try { return JSON.parse(localStorage.getItem(key) ?? 'null'); } catch { return null; }
  }
  function remember(topics, device) {
    try {
      localStorage.setItem(preference, JSON.stringify(topics));
      if (device) localStorage.setItem(registered, JSON.stringify(device));
      else localStorage.removeItem(registered);
    } catch {}
  }
  // Registers this device, then removes the record of a token iOS has replaced.
  async function register(device, topics) {
    const previous = read(registered);
    await write('PUT', { apns: device, topics });
    remember(topics, device);
    if (previous?.token && previous.token !== device.token) await write('DELETE', { apns: previous }).catch(() => {});
  }

  function start() {
    const push = window.AppShell?.push;
    if (!push?.supported) return;

    form.addEventListener('submit', async event => {
      event.preventDefault();
      const topics = new FormData(form).getAll('topics');
      button.disabled = true;
      try {
        if (!topics.length) {
          const device = await push.current().catch(() => null) ?? read(registered);
          if (device?.token) await write('DELETE', { apns: device });
          await push.disable();
          remember(topics, null);
        } else {
          let device;
          try { device = await push.enable(); }
          catch (error) {
            throw error?.name === 'NotAllowedError' ? new Error('Allow notifications for A2ABench in iOS Settings and try again.') : error;
          }
          await register(device, topics);
        }
        statusLine.textContent = topics.length ? 'Notifications saved for this device.' : 'Notifications turned off for this device.';
      } catch (error) { statusLine.textContent = error?.message || 'Could not save notifications.'; }
      finally { button.disabled = false; }
    });

    window.addEventListener('appshell:pushtoken', event => {
      const topics = read(preference);
      if (event.detail?.token && Array.isArray(topics) && topics.length && read(registered)) register(event.detail, topics).catch(() => {});
    });

    const settings = fetch('/api/push').then(response => response.ok ? response.json() : null);
    Promise.all([settings, push.current().catch(() => null)]).then(([state, device]) => {
      if (!state?.apns) return;
      const saved = device ? read(preference) : [];
      for (const box of form.querySelectorAll('input')) {
        box.disabled = box.value === 'replies' && !state.signedIn;
        box.checked = !box.disabled && Array.isArray(saved) && saved.includes(box.value);
      }
      form.hidden = false;
      const previous = read(registered);
      if (device && previous && Array.isArray(saved) && saved.length && previous.token !== device.token) register(device, saved).catch(() => {});
    }).catch(() => {});
  }

  if (window.AppShell) start();
  else window.addEventListener('appshell:ready', start, { once: true });
})();
