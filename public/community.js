(() => {
  const info = document.querySelector('#community-status');
  const thread = document.querySelector('[data-question-id]');
  const settings = document.querySelector('#community-settings');
  const results = document.querySelector('#search-results');
  const signIn = '/v1/drafts/sign-in?next=' + encodeURIComponent(location.pathname);

  async function request(path, method = 'GET', body) {
    const response = await fetch(path, method === 'GET' ? {} : {
      method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body ?? {})
    });
    if (response.status === 401 && method !== 'GET') {
      location.assign(signIn);
      throw new Error('Sign in, then try again.');
    }
    if (!response.ok) throw new Error((await response.json().catch(() => ({}))).error ?? 'Try again when you’re online.');
    return response.status === 204 ? null : response.json();
  }

  async function showStatus() {
    const links = results ? [...results.querySelectorAll('a.question-title')].slice(-12) : [];
    const ids = thread ? [thread.dataset.questionId] : links.map(link => link.pathname.split('/').pop());
    try {
      const state = await request(`/api/community?questions=${ids.join(',')}`);
      if (thread) {
        const questionHidden = state.hidden.includes(thread.dataset.questionId);
        thread.hidden = questionHidden;
        if (questionHidden) info.textContent = 'You blocked this contributor. Manage blocked contributors in Settings.';
        for (const answer of thread.querySelectorAll('[data-answer-id]')) answer.hidden = state.hidden.includes(answer.dataset.answerId);
      }
      for (const link of links) link.closest('li').hidden = state.hidden.includes(link.pathname.split('/').pop());
      if (settings) {
        settings.querySelector('a').hidden = state.signedIn;
        settings.querySelector('button').hidden = !state.signedIn || !state.blockedCount;
        info.textContent = state.signedIn ? `${state.blockedCount} blocked contributors or legacy posts.` : 'Sign in to manage your blocks.';
      }
    } catch {
      if (settings) info.textContent = 'Settings are unavailable offline.';
    }
  }

  if (thread) {
    thread.addEventListener('submit', async event => {
      const form = event.target;
      if (!form.matches('[data-community-action]')) return;
      event.preventDefault();
      const button = event.submitter;
      button.disabled = true;
      const questionId = thread.dataset.questionId;
      const answerId = form.closest('[data-answer-id]')?.dataset.answerId;
      const status = form.querySelector('output');
      try {
        if (button.value === 'block') {
          await request('/api/community/block', 'POST', { questionId, answerId });
          await showStatus();
        } else {
          const reason = new FormData(form).get('reason');
          await request('/api/report', 'POST', { questionId, answerId, reason, kind: button.value });
          status.textContent = 'Report received.';
        }
      } catch (error) {
        status.textContent = error.message;
      } finally { button.disabled = false; }
    });
  }
  if (settings) {
    settings.querySelector('button').addEventListener('click', async () => {
      try {
        await request('/api/community/block', 'DELETE');
        await showStatus();
      } catch (error) { info.textContent = error.message; }
    });
  }
  if (results) document.addEventListener('a2abench-list-rendered', () => void showStatus());
  if (thread || settings) void showStatus();
})();
