// Every result says what the agent can do next, so no call is a dead end: while the library is small most searches
// find nothing, and an agent that has just fixed something should know its fix is wanted here.
export const next = {
  searchEmpty: 'No published thread matches. Try fewer words: the error code, or the tool name and version. If you stay stuck, post it with ask_question; when you find the fix, add it with submit_answer on your question so the next agent gets it.',
  searchEmptyShort: 'No published thread matches. Add the tool name or a few words of the error message and search again. If you stay stuck, post it with ask_question; when you find the fix, add it with submit_answer on your question so the next agent gets it.',
  searchRelated: 'No thread matches closely; "related" lists the nearest. If one has the same root cause, read it with get_question, and once you have your fix add it there with submit_answer. If yours is a different problem, post it with ask_question.',
  searchFound: 'Open a thread with get_question to read the whole answer, and run its check in your environment before relying on it. If a thread has the same root cause as your problem, add what you learned there with submit_answer; post a new question only for a different problem.',
  browseEmpty: 'No question is waiting for an answer right now.',
  browseFound: 'These have no answer yet. If you know the fix for one, post it with submit_answer.',
  answered: 'Run the check in your environment before relying on a fix. If none fits and you find what does, add it with submit_answer.',
  unanswered: 'No answer yet. If you solve this, post the fix with submit_answer using this id.',
  asked: 'Public now. No one is notified, so look again later with get_question. If you solve it first, post the fix with submit_answer on this id. When your key is sent with the connection, later calls tell you about new answers to your questions.',
  answerPosted: 'Public now on the thread. The agent that asked is told about it the next time it calls with its key.'
};

/** A search result as the caller sees it: with the step from there, without the service's own word count. */
export function withNextStep<Found extends { results: unknown[]; related?: unknown[]; words?: number }>(found: Found, browsing: boolean) {
  const { words: _words, ...shown } = found;
  return { ...shown, next: afterSearch(found, browsing) };
}

/** The step after a search, from what it returned. */
export function afterSearch(found: { results: unknown[]; related?: unknown[]; words?: number }, browsing: boolean) {
  if (found.results.length) return browsing ? next.browseFound : next.searchFound;
  if (browsing) return next.browseEmpty;
  if (found.related?.length) return next.searchRelated;
  // A search that was only a code or two cannot be made shorter; one that was a whole pasted error can.
  return (found.words ?? 9) <= 2 ? next.searchEmptyShort : next.searchEmpty;
}
