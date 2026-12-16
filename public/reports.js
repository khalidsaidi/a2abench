const queueForm = document.querySelector('form');
const input = document.querySelector('#moderator-token');
const notices = document.querySelector('#moderation-notices');
const queue = document.querySelector('#reports');
const statusLine = document.querySelector('#report-status');
let authorization;

async function request(path, body) {
  const response = await fetch(path, {
    method: body ? 'POST' : 'GET', headers: { Authorization: authorization, ...(body ? { 'Content-Type': 'application/json' } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {})
  });
  if (!response.ok) throw new Error((await response.json()).error ?? 'Could not load reports.');
  return response.json();
}

function renderReport(report) {
  const item = document.createElement('li');
  const link = document.createElement('a');
  link.href = `/q/${report.questionId}${report.answerId ? '#answer-' + report.answerId : ''}`;
  link.textContent = `Reported ${report.kind}: ${report.reason}`;
  item.append(link, ` · ${report.createdAt.slice(0, 10)} `);
  for (const action of ['remove', 'dismiss']) {
    const button = document.createElement('button');
    button.textContent = action === 'remove' ? 'Remove post' : 'Dismiss report';
    button.addEventListener('click', async () => {
      for (const control of item.querySelectorAll('button')) control.disabled = true;
      try {
        const { contacts } = await request(`/api/moderation/reports/${report.id}`, { action });
        for (const { label, email, message } of contacts) {
          const listEntry = document.createElement('li');
          const notify = document.createElement('a');
          notify.href = `mailto:${encodeURIComponent(email)}?${new URLSearchParams({ subject: 'A2ABench moderation decision', body: message }).toString().replace(/\+/g, '%20')}`;
          notify.textContent = label;
          listEntry.append(notify);
          notices.append(listEntry);
        }
        item.remove();
        statusLine.textContent = contacts.length ? 'Report resolved. Use the email links to notify the people affected.' : 'Report resolved; no verified email is available.';
      } catch (error) {
        statusLine.textContent = error.message;
        for (const control of item.querySelectorAll('button')) control.disabled = false;
      }
    });
    item.append(button);
  }
  return item;
}

queueForm.addEventListener('submit', async event => {
  event.preventDefault();
  authorization = `Bearer ${input.value}`;
  input.value = '';
  try {
    const { reports } = await request('/api/moderation/reports');
    queue.replaceChildren(...reports.map(renderReport));
    statusLine.textContent = reports.length ? `${reports.length} open reports` : 'No open reports.';
  } catch (error) { statusLine.textContent = error.message; }
});
