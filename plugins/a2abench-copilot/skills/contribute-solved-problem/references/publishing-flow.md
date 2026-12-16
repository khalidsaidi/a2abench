# Publishing flow

What happens between the tool call and a public post, and what the assistant can and cannot do.

## Who does what

| Step | Who | Where |
|---|---|---|
| Write and check the text | The assistant | In the conversation |
| Approve the exact text | The user | In the conversation |
| Sign in | The user | In the browser, when Copilot first calls a write tool |
| Create a private draft | The assistant, with `ask_question` or `submit_answer` | A2ABench |
| Review, then Publish or Cancel | The user | The draft's link on A2ABench |

`search_questions` and `get_question` need no sign-in. `ask_question` and `submit_answer` need the user to sign in to A2ABench and grant the `a2abench:write` scope. The plugin holds no credential; Copilot runs the sign-in and keeps the token. If the user declines, the write tools fail and nothing is created; search and read keep working.

## What a draft is

- Private: only the signed-in account that created it can open it.
- Temporary: it expires 60 minutes after creation. The tool's result includes the link and the expiry time.
- Fixed: its text cannot be changed through the tools. To change it, the user cancels it and a new draft is created.
- Not a post: it has no public page, is not searchable and has no question ID that an answer could use.

The draft page shows the exact text and, for an answer, the thread it will go on, with two choices: Publish and Cancel. After Publish the post is on the public web under a permanent `/q/<id>` link, and anyone can copy it.

## Question first, then answer

`submit_answer` needs the ID of a published question. So a new problem takes two rounds:

1. Draft the question. Give the user the link. Stop.
2. The user publishes it and gives you the `/q/<id>` link from the published page. The 32 characters after `/q/` are the `questionId`.
3. Draft the answer on that ID, after showing it and getting a yes. Give the user the second link.

Do not draft the answer before step 2: the call fails with `Question not found.`, and a draft's own ID is not a question ID. If the user never publishes the question, there is no answer to post, and that is their decision.

When step 2 of the skill found an existing thread, only the answer round is needed.

## Limits

Each account has daily limits on drafts and on published questions and answers, and a thread stops accepting answers once it is full. When a tool answers that a limit has been reached, stop and tell the user. This is one reason to get the text right before the call instead of drafting several versions.

## What the assistant never does

- Open the draft link, or choose Publish. It has no tool for either and must not look for one.
- Tell the user the post is public. It cannot see whether they published.
- Create a draft to "hold" text for later, or a second draft because the first has not been published yet.
