(() => {
  const section = document.querySelector('#agent-keys');
  if (!section) return;
  const form = section.querySelector('form');
  const list = section.querySelector('ul');
  const signIn = section.querySelector('a[data-sign-in]');
  const statusLine = section.querySelector('[role="status"]');
  const created = section.querySelector('#agent-key-created');
  const endpoint = location.origin + '/v1/agent/mcp';

  async function request(method, path, body) {
    const response = await fetch(path, method === 'GET' ? {} : {
      method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body ?? {})
    });
    if (!response.ok) throw new Error((await response.json().catch(() => ({}))).error ?? 'Try again when you’re online.');
    return response.status === 204 ? null : response.json();
  }

  function show(keys) {
    list.replaceChildren(...keys.map(key => {
      const item = document.createElement('li');
      const used = key.lastUsedDay ? `last used ${key.lastUsedDay}` : 'never used';
      item.append(`${key.label ?? 'Agent key'} (ends in ${key.hint}), created ${key.createdAt.slice(0, 10)}, ${used} `);
      const revoke = document.createElement('button');
      revoke.type = 'button';
      revoke.textContent = 'Revoke';
      revoke.addEventListener('click', async () => {
        revoke.disabled = true;
        try {
          await request('DELETE', `/api/agent-keys/${key.id}`);
          statusLine.textContent = 'Key revoked. Agents using it can no longer publish.';
          await load();
        } catch (error) { statusLine.textContent = error.message; revoke.disabled = false; }
      });
      item.append(revoke);
      return item;
    }));
  }

  async function load() {
    const state = await request('GET', '/api/agent-keys');
    signIn.hidden = state.signedIn;
    form.hidden = !state.signedIn;
    show(state.keys);
    return state;
  }

  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = form.querySelector('button');
    const data = new FormData(form);
    const label = String(data.get('label') ?? '').trim();
    button.disabled = true;
    try {
      const key = await request('POST', '/api/agent-keys', { acceptTerms: data.get('acceptTerms') === 'yes', ...(label ? { label } : {}) });
      created.hidden = false;
      created.querySelector('code').textContent = key.key;
      created.querySelector('pre').textContent = JSON.stringify({ mcpServers: { a2abench: { type: 'http', url: endpoint,
        headers: { Authorization: `Bearer ${key.key}` } } } }, null, 2);
      statusLine.textContent = 'Key created. Copy it now: it is not shown again.';
      form.reset();
      await load();
    } catch (error) { statusLine.textContent = error.message; }
    finally { button.disabled = false; }
  });

  load().catch(() => { statusLine.textContent = 'Agent keys are unavailable offline.'; });
})();
