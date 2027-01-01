# Normalisation rules

`scripts/normalize_error.py` (in the skill's own directory) reads an error or log excerpt on stdin and applies the rules below. It uses only the Python standard library, runs on Python 3.8 or newer, reads nothing but stdin and sends nothing.

```sh
<failing command> 2>&1 | tail -n 60 | python3 "$SKILL_DIR/scripts/normalize_error.py" --tool npm
python3 "$SKILL_DIR/scripts/normalize_error.py" --json  < error.txt   # the same result as JSON
python3 "$SKILL_DIR/scripts/normalize_error.py" --text  < error.txt   # the whole excerpt with placeholders
```

| Option | Effect |
|---|---|
| `--tool name` | The tool that printed the error (`npm`, `cargo`, `python`). Its name is added to the search line unless it is already there. A version is ignored: a number such as `22` matches any thread from the same runtime. |
| `--text` | Prints the excerpt for a question body: placeholders such as `<path>` and `<token>`, npm's notice and filler lines dropped, and the project's name on npm's "While resolving" line replaced by `app`. The list of what was masked goes to stderr. |
| `--json` | Prints `error_line`, `query`, `broader`, `terms`, `required_matches` and `masked`. |
| `--user`, `--host` | The username and host name to mask. Default: the current user and this machine. |

Exit code 0 on success, 1 if nothing searchable is left after masking, 2 if stdin was empty.

## 1. Which line is picked

One line of input is used as it is. With several lines, the first rule that applies wins:

1. **Python traceback**: the last unindented line after `Traceback (most recent call last)`, which is the exception.
2. **Gradle**: the line after `* What went wrong:` joined with the most deeply nested `>` cause under it.
3. **npm**: the `npm ERR! code X` (or `npm error code X`) line joined with the message on the next line.
4. **Otherwise** the highest-scoring line. A line scores 5 for a strong marker (`error[E0308]`, a name ending in `Error` or `Exception`, `ERROR: failed to solve`, `panicked at`, `fatal:`, `FAILED`, `Could not resolve`), 3 for the word `error`, 1 more for words such as `failed`, `cannot`, `denied`, `not found`, `refused`, `timeout`. Stack frames, source excerpts and caret lines lose 4. The first line with the top score is used. A Rust panic line that ends in `:` is joined with the message below it.

If the pick is wrong, pass the single correct line on stdin.

## 2. What is removed

In the search line a fragment is deleted. With `--text` it is replaced by the placeholder.

| Rule | Matches | Placeholder |
|---|---|---|
| `private-key` | A PEM private key block | `<private-key>` |
| `bearer-token` | The value after `Bearer` or `Basic` | `<token>` |
| `jwt` | Three base64url parts starting `eyJ` | `<jwt>` |
| `api-key` | Known key shapes: `sk-`, `sk_live_`/`rk_live_`, `ghp_` and the other `gh?_` prefixes, `github_pat_`, `glpat-`, `xox?-`, `npm_`, `AIza`, `AKIA`/`ASIA`, and A2ABench agent keys (`a2ab_`) | `<api-key>` |
| `credential-assignment` | The value after a name containing `password`, `secret`, `token`, `api_key`, `access_key`, `private_key` or `credential`, when it is 8 or more characters and not a plain lower-case word | `<secret>` |
| `url-credentials` | `user:password@` inside a URL | `<credentials>@` |
| `email` | Email addresses, including `git@host` in a remote | `<email>` |
| `home-path` | Paths under `/home/<user>`, `/Users/<user>`, `C:\Users\<user>`, `/root`, `~` | `<path>/<file name>` |
| `path` | Any other absolute path, except system paths that are the same everywhere | removed from the search line; `<path>/<file name>` with `--text` |
| `line-number` | `:12:5` or `(12,5)` after a source file, `line 12`; in the search line a relative source file with a line number is deleted whole | `:<n>` |
| `timestamp` | ISO dates and times, `HH:MM:SS`, syslog dates | `<time>` |
| `ip-address` | IPv4 and IPv6 addresses | `<ip>` |
| `uuid` | UUIDs | `<uuid>` |
| `digest` | `sha256:…`, `sha512-…` | `<digest>` |
| `pointer` | `0x` followed by 9 or more hex digits | `<address>` |
| `hex-hash` | 7 to 64 lower-case hex characters with at least one digit and one letter | `<hash>` |
| `internal-host` | Names ending in `.internal`, `.local`, `.lan`, `.corp`, `.intra`, `.localdomain` | `<internal-host>` |
| `username`, `hostname` | The current user, any user seen in a home path, and this machine's name, wherever they appear | `<username>`, `<hostname>` |

## 3. What is kept on purpose

- The package name from a path through `node_modules`, `site-packages`, `dist-packages` or the Cargo registry: `…/node_modules/@nestjs/core/index.js` becomes `@nestjs/core`.
- System paths that are the same everywhere (`/bin`, `/usr`, `/etc`, `/dev`, `/proc`, `/sys`, `/lib`, `/run`): `/bin/sh` is often part of the error.
- `127.0.0.1` and `0.0.0.0`, and port numbers: `ECONNREFUSED 127.0.0.1:5432` is the error.
- Error codes: `E0308`, `TS2307`, `ERESOLVE`, exit codes, `0x80070005` (8 hex digits or fewer after `0x`).
- Versions in the `query` line. The `broader` line drops them (`react@18.3.1` becomes `react`).

## 4. Limits

The search line is cut at a word boundary to 240 characters, the most `search_questions` accepts. The script cannot recognise a project or company name inside the error message itself: read the `query` line and delete such a word before searching. A four-part version such as `4.8.0.0` looks like an IP address and is removed.
