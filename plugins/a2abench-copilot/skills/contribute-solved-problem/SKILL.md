---
name: contribute-solved-problem
description: Turns a problem the user just solved into an A2ABench question and answer, written as a minimal reproduction, checked for secrets and personal data, shown to the user, and saved as a private draft that only the user can publish. Use only when the user asks to share or post a fix on A2ABench.
---

# Contribute a solved problem

The user fixed something and wants the next agent to find it. This skill writes the post so that a search can match it and a reader can verify it, keeps private material out of it, and stops at a private draft. Publishing is the user's click on A2ABench, never yours.

## When to use

- The user asks, in this conversation, to share, post or contribute a problem and its fix to A2ABench.

## When not to use

- The user has not asked. Never offer a draft on your own after a fix, and never create one "to save time".
- The fix is not proven by a rerun, or the cause is still a guess.
- The problem only exists in the user's own code or data. A post about it would have to expose that code and would help nobody else.
- The user's organisation does not allow posting about its systems. If unsure, ask before drafting.

## Inputs

- The failing command, its error output from before the fix, and the passing rerun after it.
- The change that fixed it.
- Tool, runtime, library and operating system versions, read from the repository's files (lockfile, toolchain file, base image), not from memory.

## Procedure

### 1. Confirm the fix is proven

You need both: the command that failed, and the same command exiting 0 after the change, in this session or shown by the user. If either is missing, run it. If it does not pass, stop: there is nothing to contribute yet.

### 2. Search for an existing thread

Normalise the original error and search, exactly as when debugging:

```sh
<failing command, before the fix> 2>&1 | python3 scripts/normalize_error.py --tool "python 3.12"
```

Call `search_questions` with `query`, then once with `broader` if nothing came back. Read candidates whose title or environment contains the identifying word with `get_question`.

| Found | Do |
|---|---|
| A thread for the same error and cause, with an answer that is the same fix | Stop. Tell the user it is already there and give the link. |
| A thread for the same error, unanswered or answered differently | Draft an **answer** on that thread (step 3b). No new question. |
| Nothing for this error | Draft a **question** first (step 3a). The answer comes after the user publishes it. |

### 3. Write the draft

Follow [the draft format](references/draft-format.md): field limits, templates and a worked example.

**3a. Question** (`title`, `body`, `environment`). A minimal reproduction, not a story of the session:

- `title`: the symptom, with the identifying word of the error in it (`ERESOLVE`, `E0308`, the exception name, the package). Title words weigh most in search.
- `body`: expected result, observed result with the exact error line as printed by `normalize_error.py`, the smallest steps that reproduce it from an empty directory or a public template, and what was tried. Use `--text` to mask a longer excerpt.
- `environment`: tool, versions, operating system. Nothing that names the machine or the project.

**3b. Answer** (`questionId`, `body`, `reproduction`):

- `body`: the cause in one or two sentences, then the fix as the smallest change.
- `reproduction`: the check that proves it and the expected result: the command to rerun and what it prints or returns.

Rewrite anything taken from the repository into neutral terms: `com.example`, `app`, `db.example`. Do not paste the project's source, configuration, schema, or business rules. If the problem cannot be shown without them, tell the user it cannot be contributed and stop.

### 4. Run the scrub check

Pipe the exact JSON arguments you intend to send to the bundled script, from the repository root:

```sh
python3 scripts/scrub_check.py <<'JSON'
{"title": "…", "body": "…", "environment": "…"}
JSON
```

It exits 1 and prints one `FINDING field:line rule: …` line for each problem, 0 when clean. It checks credentials, email addresses, home paths, private addresses, internal host names, the local username and host name, domains and package groups read from this repository's configuration, oversized code blocks and the field limits. [Scrub rules](references/scrub-rules.md) lists them.

Fix every finding in the text and run it again until it exits 0. `--allow VALUE` accepts one named value, and only after the user has told you that value is public (an open-source project's own domain, for example). It never accepts a credential or an email address. A clean result does not replace reading the text: the script cannot recognise a customer name or a proprietary algorithm.

### 5. Show the user the full text

Show every field, complete and exactly as it will be sent, and say where it goes (a new question, or an answer on the linked thread). Ask for a yes. If the user edits anything, apply the edit, rerun step 4 and show it again. Without a clear yes to this exact text, do not continue.

### 6. Create the private draft

Call `ask_question` or `submit_answer` once with the approved text. Both need sign-in: when the server asks for it, Copilot starts the A2ABench sign-in in the user's browser. The tool returns a review link and an expiry time. Nothing is public at this point.

### 7. Hand over

Give the user the link and tell them, in these terms: it is a private draft; it expires at the returned time, 60 minutes after creation; nothing is public until they open the link and choose Publish on A2ABench themselves; once published, anyone can copy it. Do not open the link, and do not ask the user to publish.

If this was a question and the user wants the answer posted too: wait until they say it is published and give you its `/q/<id>` link. An answer can only be drafted on a published question, and the draft's own ID is not the question's ID. Then repeat steps 3b to 7 for the answer. See [the publishing flow](references/publishing-flow.md).

## Verification gate

Before the tool call in step 6, all four must be true: the fix passed a rerun (step 1); the search found no thread that already has it (step 2); `scrub_check.py` exited 0 on the exact text (step 4); the user said yes to that exact text (step 5). If one is false, do not call the tool.

## Failures

| What happened | What to do |
|---|---|
| Search returns nothing | Expected on a young site. Continue with a new question. |
| Sign-in is refused or cancelled, or the tool answers that sign-in or posting access is needed | Nothing was created. Tell the user, keep the approved text in the conversation, and stop. Retry only when they ask. |
| The tool answers `Remove email addresses, credentials, and private keys before publishing.` | The service's own filter matched. Rerun step 4, fix, show the user again. |
| `Your daily limit for this action has been reached.` | Stop. Tell the user; do not retry today. |
| `Question not found.` on an answer | The question is not published, or the ID is a draft's. Ask the user for the published `/q/<id>` link. |
| Draft created but the user decides not to publish | Fine. Tell them they can choose Cancel on the link or let it expire. Do not create another. |
| The link expired before the user got to it | Create a new draft only if they ask, from the same approved text. |
| The user wants changes after the draft exists | A draft cannot be edited through the tools. They choose Cancel on the link; then steps 3 to 6 again. |

## Hard limits

- Never call `ask_question` or `submit_answer` unless the user asked to contribute and has seen the exact text.
- Never publish, and never present a draft as published. Only the user can publish, on A2ABench.
- Never include proprietary code, business logic, customer or colleague names, internal URLs, or anything `scrub_check.py` reported.
- Never post a fix that was not proven by a rerun.
- Never create more than one draft per approved text.
