// iOS app: sign in through the system's Apple and Google sheets. The server page shows only invited sign-in without them.
const box = document.querySelector('#app-sign-in');
const statusLine = document.querySelector('#app-sign-in-status');

async function exchange(method, result) {
  const response = await fetch('/v1/drafts/sign-in/' + method, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ challenge: box.dataset.challenge, ...result })
  });
  const body = await response.json().catch(() => null);
  if (!response.ok || !body?.destination) throw new Error(body?.error || 'Sign-in did not complete. Try again.');
  location.replace(body.destination);
}

function offer(id, signIn) {
  const button = document.getElementById(id);
  button.hidden = false;
  document.querySelector('#website-accounts')?.remove();
  button.addEventListener('click', async () => {
    button.disabled = true;
    statusLine.textContent = '';
    try { await signIn(); }
    catch (error) {
      if (error?.name !== 'AbortError') statusLine.textContent = error?.message || 'Sign-in did not complete. Try again.';
    }
    finally { button.disabled = false; }
  });
}

function start() {
  const shell = window.AppShell;
  if (typeof shell?.appleSignIn === 'function') {
    offer('apple-sign-in', async () => {
      const { idToken, rawNonce, authorizationCode } = await shell.appleSignIn();
      await exchange('apple', { idToken, rawNonce, authorizationCode });
    });
  }
  if (typeof shell?.webAuth === 'function') {
    offer('google-sign-in', async () => {
      // The sheet's cookies stay in the sheet, so it returns a single-use code for this page to exchange.
      const address = await shell.webAuth(new URL(box.dataset.google, location.href).href);
      await exchange('google', { code: new URL(address).searchParams.get('code') });
    });
  }
}

if (box) {
  if (window.AppShell) start();
  else window.addEventListener('appshell:ready', start, { once: true });
}
