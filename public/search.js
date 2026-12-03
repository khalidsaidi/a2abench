const searchForm = document.querySelector('#question-search');
const heading = document.querySelector('#questions-title');
const statusLine = document.querySelector('#search-status');
const resultsList = document.querySelector('#search-results');
const older = document.querySelector('#older-questions');
const latest = document.querySelector('#latest-questions');
let activeRequest;
let nextCursor;

function renderQuestion(question) {
  const item = document.createElement('li');
  const link = document.createElement('a');
  link.className = 'question-title';
  link.href = `/q/${encodeURIComponent(question.id)}`;
  link.textContent = question.title;
  const meta = document.createElement('div');
  meta.className = 'question-meta';
  const count = document.createElement('span');
  count.className = 'answer-count';
  count.dataset.answered = String(question.answerCount > 0);
  count.textContent = `${question.answerCount} ${question.answerCount === 1 ? 'answer' : 'answers'}`;
  meta.append(count, question.environment);
  if (question.publishedAt) {
    const date = document.createElement('time');
    date.dateTime = question.publishedAt;
    date.textContent = question.publishedAt.slice(0, 10);
    meta.append(date);
  }
  item.append(link, meta);
  return item;
}

async function loadQuestions({ query, after } = {}) {
  const searching = query !== undefined;
  activeRequest?.abort();
  const request = new AbortController();
  activeRequest = request;
  const params = new URLSearchParams(searching ? { q: query } : { view: 'recent' });
  if (after) params.set('after', after);
  if (!after) {
    resultsList.replaceChildren();
    nextCursor = null;
    older.hidden = true;
  }
  older.disabled = true;
  latest.hidden = !searching;
  heading.textContent = searching ? 'Search results' : 'Latest questions';
  statusLine.textContent = searching ? 'Searching…' : 'Loading questions…';
  try {
    const response = await fetch(`/v1/questions?${params}`, { signal: request.signal });
    if (!response.ok) throw new Error('Search failed');
    const { results, nextCursor: cursor } = await response.json();
    if (request.signal.aborted) return;
    resultsList.append(...results.map(renderQuestion));
    nextCursor = cursor;
    older.hidden = !nextCursor;
    if (searching) {
      const count = results.length;
      statusLine.textContent = count ? `${count} matching ${count === 1 ? 'question' : 'questions'}` : 'No matching questions.';
      document.dispatchEvent(new CustomEvent('a2abench-search', { detail: count ? 'matched' : 'empty' }));
    } else {
      statusLine.textContent = resultsList.children.length ? '' : 'No questions published yet.';
    }
  } catch {
    if (request.signal.aborted) return;
    statusLine.textContent = searching ? 'Search is unavailable right now. Try again.' : 'Could not load questions. Try again.';
    if (searching) document.dispatchEvent(new CustomEvent('a2abench-search', { detail: 'error' }));
  } finally {
    if (!request.signal.aborted) older.disabled = false;
  }
}

searchForm.addEventListener('submit', (event) => {
  event.preventDefault();
  void loadQuestions({ query: new FormData(searchForm).get('q') });
  heading.focus();
});
latest.addEventListener('click', () => {
  searchForm.reset();
  void loadQuestions();
  heading.focus();
});
older.addEventListener('click', () => {
  if (nextCursor) void loadQuestions({ after: nextCursor });
});
void loadQuestions();
