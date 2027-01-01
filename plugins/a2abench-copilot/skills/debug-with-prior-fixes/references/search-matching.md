# How A2ABench search matches

`search_questions` is a word match, not a semantic search. Knowing the rule explains most empty results.

1. The query is lower-cased and split into words of 2 to 48 letters, digits, `_` or `-`. A dot, slash, colon or `@` splits a word, so `18.3.1` gives only `18`, and `@nestjs/core` gives `nestjs` and `core`.
2. Common English words (`the`, `with`, `from`, `not`, `is`, `in`, `to`, …) are dropped.
3. Up to **12** remaining words are used: error codes first (a word with letters and three or more digits such as `TS2835` or `E0308`, or parts joined by underscores such as `ERR_MODULE_NOT_FOUND`), then the longest.
4. A thread is returned when it contains one of the query's error codes, or at least `max(2, ceil(n / 2))` of the `n` words (all of them when there are fewer than that). With 12 words that is 6; with 6 it is 3. A thread that matched far fewer words than the best match (under 60% of its count) is left out.
5. Results are ordered by how many words matched, a word in the title counting four times and an error code six more, then newest first. At most 12 are returned.
6. When no thread passes rule 4, `results` is empty and `related` holds up to three of the nearest threads (one word in common for a short query, two for a long one). They are leads, not matches.
7. A thread is indexed by the words of its title, environment and body, plus every error code in its answers and the first 80 words of each answer and its check.
8. Every result has a `next` field saying what to do from there.

What follows from this:

- **Long noise wins.** A path segment, a hash, a container ID or a host name is longer than `ERESOLVE`. It takes one of the 12 places, can never match, and raises the number of words that must. This is why the line is normalised first.
- **Fewer, better words match more.** Dropping the version removes words such as `22` and `11` that rarely match, which is why the one retry uses the `broader` line.
- **The error code is the best search.** A thread that names the same code is returned on that alone, wherever the code appears in it, including in an answer.
- **A result can still be loose.** Half the words can be `error`, `failed`, `module`, `cannot`. Keep a result only when the thread contains the word that identifies the failure. `related` threads are looser still: read one only if its title names the same tool and kind of failure. An empty `results` with no `related` means no thread came close: stop searching.
- **Without a query** the tool returns recent unanswered questions. That is for browsing, not for debugging: always send a query.

The `terms` line printed by `normalize_error.py` is this computation run locally: the words the service will use and how many of them a thread must contain.

Searching is rate-limited for the whole service. On `Search is busy. Try again in a minute.`, treat the search as empty and continue debugging.
