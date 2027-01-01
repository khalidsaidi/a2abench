#!/usr/bin/env python3
"""Turn an error or log excerpt into an A2ABench search line.

Reads the excerpt on stdin. Picks the error line, removes secrets and the
fragments that differ on every machine or run, and prints:

    query:    the search line (at most 240 characters)
    broader:  the same line without version numbers, for the one retry
    terms:    the words A2ABench will match on, and how many must match
    masked:   what was removed, by rule

With --text it prints the whole excerpt with placeholders instead, for use
in a question body. With --json it prints the search result as JSON.

Standard library only. Python 3.8 or newer. Nothing is sent anywhere.
The rules are documented in references/normalization-rules.md.
"""

import argparse
import getpass
import json
import math
import re
import socket
import sys

MAX_QUERY = 240   # search_questions accepts 2-240 characters
MAX_TERMS = 12    # A2ABench matches on 12 words of a query: error codes first, then the longest

# Words A2ABench ignores in a query.
COMMON_WORDS = frozenset(
    "and are can could did does for from had has have how into not that "
    "the their then there these they this those too was were what when "
    "where which who why will with within would you your is in to of an it "
    "its on at as by be or if no do so we my me up but all any out use "
    "used using get got set run ran running also than while after before "
    "only just still each both more most some such same other new one two "
    "via per see try tried trying need needs want done make made".split()
)

CODE_EXT = (
    r"(?:js|jsx|ts|tsx|mjs|cjs|mts|cts|py|pyi|rs|go|java|kt|kts|rb|php|c|cc|cpp|"
    r"h|hpp|cs|swift|scala|gradle|vue|svelte|sh|ex|exs|dart|lua|toml|json|yaml|yml)"
)

# (rule, pattern, placeholder). A group named "keep" is kept in the output.
# mask() applies them in a fixed order: secrets first, then the volatile fragments.
RULES = [
    ("private-key",
     re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)", re.S),
     "<private-key>"),
    ("bearer-token",
     re.compile(r"(?P<keep>\b(?:Bearer|Basic)\s+)[A-Za-z0-9._~+/=-]{8,}", re.I),
     "<token>"),
    ("jwt",
     re.compile(r"\beyJ[A-Za-z0-9_-]{5,}\.eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}"),
     "<jwt>"),
    ("api-key",
     re.compile(
         r"\b(?:sk-[A-Za-z0-9_-]{16,}|[sr]k_(?:live|test)_[A-Za-z0-9]{10,}|"
         r"gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|"
         r"glpat-[A-Za-z0-9_-]{16,}|xox[abposr]-[A-Za-z0-9-]{10,}|"
         r"npm_[A-Za-z0-9]{20,}|AIza[A-Za-z0-9_-]{30,}|(?:AKIA|ASIA)[0-9A-Z]{16}|a2ab_[A-Za-z0-9_-]{20,})"),
     "<api-key>"),
    ("credential-assignment",
     re.compile(
         r"(?P<keep>\b[\w.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|"
         r"private[_-]?key|credential)[\w.-]*\s*[=:]\s*[\"']?)"
         r"(?=[^\s\"'`,;&]*[0-9A-Z_+/=-])[^\s\"'`,;&<]{8,}", re.I),
     "<secret>"),
    ("url-credentials",
     re.compile(r"(?P<keep>\b[a-z][a-z0-9+.-]*://)[^\s/:@]+:[^\s/@]+@", re.I),
     "<credentials>@"),
    ("email",
     re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b"),
     "<email>"),
    ("timestamp",
     re.compile(
         r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}[:_]\d{2}(?:[:_]\d{2})?(?:[.,_]\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?"
         r"|\b(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)\s+)?(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)"
         r"\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}(?:\s+\d{4})?"
         r"|\b\d{2}:\d{2}:\d{2}(?:[.,]\d+)?\b"),
     "<time>"),
    ("uuid",
     re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"),
     "<uuid>"),
    ("digest",
     re.compile(r"\bsha(?:1|256|384|512)[:-][A-Za-z0-9+/=]{16,}"),
     "<digest>"),
    ("pointer",
     re.compile(r"\b0x[0-9a-fA-F]{9,}\b"),
     "<address>"),
    ("hex-hash",
     re.compile(r"\b(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])[0-9a-f]{7,64}\b"),
     "<hash>"),
    ("internal-host",
     re.compile(
         r"\b[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.(?:internal|local|lan|corp|intra|localdomain)\b"),
     "<internal-host>"),
    ("line-number",
     re.compile(
         r"(?P<keep>\." + CODE_EXT + r")(?::\d+(?::\d+)?|\(\d+,\s?\d+\))(?![\w.])"
         r"|\b(?P<keep2>line )\d+(?:, (?:column|col|in) \d+)?", re.I),
     ""),
]

IPV4 = re.compile(r"(?<![\w.@])(?:\d{1,3}\.){3}\d{1,3}(?!\w|\.\d)")
IPV6 = re.compile(
    r"(?<![\w:])(?:(?:[0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}"
    r"|(?:[0-9a-fA-F]{1,4}:){1,6}(?::[0-9a-fA-F]{1,4}){1,6})(?![\w:])")
LINE_SUFFIX = r"(?P<line>:\d+(?::\d+)?|\(\d+,\s?\d+\))?"
POSIX_PATH = re.compile(r"(?<![\w.<~:/@-])(?P<path>(?:~|\.{0,2})?/(?:[\w.@+~%-]+/)+[\w.@+~%-]*[\w@+~%-])" + LINE_SUFFIX)
RELATIVE_FILE = re.compile(
    r"(?<![\w./\\@<-])(?:[\w.@+-]+[/\\])*[\w.@+-]*\." + CODE_EXT + r"(?::\d+(?::\d+)?|\(\d+,\s?\d+\))(?![\w.])")
WINDOWS_PATH = re.compile(r"(?<![\w<])(?P<path>[A-Za-z]:\\(?:[^\\\s:*?\"<>|]+\\)+[^\\\s:*?\"<>|,;()']*)" + LINE_SUFFIX)
HOME = re.compile(r"^(?:/home/|/Users/|[A-Za-z]:\\Users\\)([^/\\]+)|^/root(?:/|$)|^~/")
PACKAGE_DIR = re.compile(
    r"(?:node_modules|site-packages|dist-packages)[/\\]((?:@[\w.-]+[/\\])?[\w.-]+)"
    r"|\.cargo[/\\]registry[/\\]src[/\\][^/\\]+[/\\]([A-Za-z_][\w-]*?)-\d")
SYSTEM_PATH = re.compile(r"/(?:bin|sbin|usr|etc|dev|proc|sys|lib|lib64|run|var/run)/")
VERSION = re.compile(r"(?:(?<=[\w)\]])@|(?<![\w.]))v?\d+(?:\.\d+){1,2}(?:[-+][0-9A-Za-z]+(?:\.[0-9A-Za-z]+)*)?(?!\w|\.\d)")
ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
GENERIC_USERS = frozenset(
    "user username you me runner ubuntu node app vscode circleci root admin home shared public".split())

STRONG = re.compile(
    r"error\[E\d+\]|\b[A-Z]\w*(?:Error|Exception)\b|npm (?:ERR!|error) code\b|"
    r"ERROR: failed to solve|panicked at|^\s*fatal:|\bFAILED\b|^E\s{2,}\S|^error:|"
    r"Could not (?:resolve|find|determine)|Execution failed for task")
WEAK = re.compile(
    r"\b(?:failed|cannot|can't|could not|unable|denied|not found|refused|timed out|"
    r"timeout|unexpected|undefined|unresolved|mismatch(?:ed)?|invalid|missing|no such)\b", re.I)
FRAME = re.compile(r"^\s+at |^\s+File \"|^\s*\d+\s*\||^\s*[\^~-]+\s*$|^\s*-->|^\s*\.\.\. \d+ more")


def _count(masked, rule):
    masked[rule] = masked.get(rule, 0) + 1


def _valid_ipv4(text):
    parts = text.split(".")
    return all(len(p) <= 3 and int(p) <= 255 for p in parts)


def mask(text, search, user=None, host=None):
    """Return (text, masked). In search mode fragments are removed, otherwise replaced."""
    masked = {}
    text = ANSI.sub("", text)
    users = set()

    def path_repl(match):
        path, line = match.group("path"), match.group("line") or ""
        home = HOME.match(path)
        if home and home.group(1) and home.group(1).lower() not in GENERIC_USERS:
            users.add(home.group(1))
        if search:
            package = None
            for package in PACKAGE_DIR.finditer(path):
                pass
            if package:
                _count(masked, "home-path" if home else "path")
                return (package.group(1) or package.group(2)).replace("\\", "/")
            if SYSTEM_PATH.match(path):
                return path  # the same on every machine, and often part of the error
            if line:
                _count(masked, "line-number")
            _count(masked, "home-path" if home else "path")
            return " "
        absolute = path.startswith("/") or re.match(r"[A-Za-z]:\\", path)
        if not home and (not absolute or SYSTEM_PATH.match(path)):
            return match.group(0)  # relative paths and paths that are the same on every machine stay readable
        _count(masked, "home-path" if home else "path")
        base = re.split(r"[/\\]", path.rstrip("/\\"))[-1]
        return ("<path>/" + base if base and base != "~" else "<path>") + line

    def ip_repl(match):
        value = match.group(0)
        if "." in value:
            if not _valid_ipv4(value) or value in ("127.0.0.1", "0.0.0.0"):
                return value
        elif not re.search(r"\d", value) or value == "::1":
            return value
        _count(masked, "ip-address")
        return " " if search else "<ip>"

    rules = {rule: (pattern, placeholder) for rule, pattern, placeholder in RULES}

    def run(*names):
        nonlocal text
        for rule in names:
            text = _apply(text, rule, rules[rule][0], rules[rule][1], search, masked)

    run("private-key", "bearer-token", "jwt", "api-key", "credential-assignment",
        "url-credentials", "email")
    text = WINDOWS_PATH.sub(path_repl, text)
    text = POSIX_PATH.sub(path_repl, text)
    if search:  # a relative file with a line number is a place in this repository
        text, found = RELATIVE_FILE.subn(" ", text)
        if found:
            masked["line-number"] = masked.get("line-number", 0) + found
    run("line-number")
    run("timestamp")
    text = IPV4.sub(ip_repl, text)
    text = IPV6.sub(ip_repl, text)
    run("uuid", "digest", "pointer", "hex-hash", "internal-host")

    names = [("username", n) for n in sorted(users | ({user} if user else set()))]
    if host:
        names.append(("hostname", host.split(".")[0]))
    for rule, name in names:
        if len(name) < 3 or name.lower() in GENERIC_USERS or name.lower() == "localhost":
            continue
        pattern = re.compile(r"(?<![\w-])" + re.escape(name) + r"(?![\w-])", re.I)
        text, found = pattern.subn(" " if search else "<" + rule + ">", text)
        if found:
            masked[rule] = masked.get(rule, 0) + found
    return text, masked


def _apply(text, rule, pattern, placeholder, search, masked):
    def repl(match):
        _count(masked, rule)
        groups = match.groupdict()
        keep = groups.get("keep") or groups.get("keep2") or ""
        if rule == "line-number":
            return keep if search or not keep else keep + ("<n>" if groups.get("keep2") else ":<n>")
        return keep + (" " if search else placeholder)
    return pattern.sub(repl, text)


def pick_error_line(text):
    """Choose the line that names the failure. One-line input is returned as is."""
    lines = [line.rstrip() for line in ANSI.sub("", text).splitlines() if line.strip()]
    if not lines:
        return ""
    if len(lines) == 1:
        return lines[0].strip()

    # Python: the exception is the last unindented line after the traceback header.
    for index in range(len(lines) - 1, -1, -1):
        if lines[index].startswith("Traceback (most recent call last)"):
            tail = [line for line in lines[index + 1:] if not line[0].isspace()]
            if tail:
                return tail[-1].strip()
            break

    # Gradle: the cause follows "* What went wrong:".
    for index, line in enumerate(lines):
        if "What went wrong:" in line:
            block = []
            for following in lines[index + 1:]:
                if following.startswith("*"):
                    break
                block.append(following)
            nested = [line for line in block[1:] if line.lstrip().startswith(">")]
            if block:  # the task that failed, then the most deeply nested cause
                deepest = max(nested, key=lambda line: len(line) - len(line.lstrip())) if nested else ""
                return (block[0].strip() + " " + deepest.strip().lstrip("> ")).strip()

    # npm: the code is on one line and the message on the next.
    for index, line in enumerate(lines[:-1]):
        if re.search(r"npm (?:ERR!|error) code\b", line) and re.match(r"npm (?:ERR!|error)", lines[index + 1]):
            found = line.strip() + " " + re.sub(r"^npm (?:ERR!|error)\s*", "", lines[index + 1].strip())
            # A dependency conflict is told apart from every other one by the two packages in it. They are public
            # package names; the project's own name, on the "While resolving" line, is left out.
            for later in lines[index + 2:]:
                conflict = re.search(r"\bpeer\s+(@?[\w./-]+)@.*\bfrom\s+(@?[\w./-]+)@", later)
                if conflict:
                    return "%s peer %s from %s" % (found, conflict.group(1), conflict.group(2))
            return found

    best, best_score = lines[0], -99
    for index, line in enumerate(lines):
        score = 0
        if STRONG.search(line):
            score += 5
        elif re.search(r"\berror\b", line, re.I):
            score += 3
        if WEAK.search(line):
            score += 1
        if FRAME.search(line):
            score -= 4
        if len(line.strip()) < 12:
            score -= 2
        if score > best_score:
            best, best_score, best_index = line, score, index
    best = best.strip()
    following = lines[best_index + 1].strip() if best_index + 1 < len(lines) else ""
    # A Rust panic prints the location first and the message on the next line.
    if "panicked at" in best and best.endswith(":") and following:
        best += " " + following
    return best


def tidy(line):
    line = re.sub(r"^(?:\[[^\]]*\]\s*)+", "", line.strip())          # leading [tags]
    line = re.sub(r"(?<!\w)\(\s*\)|\[\s*\]|\{\s*\}|\"\s*\"|'\s*'|`\s*`|<\s*>", " ", line)
    line = re.sub(r"\s+([,;:.)\]])", r"\1", line)
    line = re.sub(r"(?<=[\w)\]])[:@]+(?=[.,;)]|$)", "", line)                    # separators left dangling
    line = re.sub(r"\s+", " ", line).strip(" -:;,|")
    return line


def clip(line, limit=MAX_QUERY):
    if len(line) <= limit:
        return line
    return line[:limit + 1].rsplit(" ", 1)[0].rstrip(" -:;,|")


def is_code(word):
    """A word that looks like an error code (TS2835, ERR_MODULE_NOT_FOUND). Keep equal to isCode in the service."""
    return (bool(re.search(r"[a-z]", word, re.I)) and len(re.findall(r"\d", word)) >= 3) or (
        len(word) >= 8 and bool(re.search(r"[a-z0-9]_[a-z0-9]", word, re.I)))


def search_terms(query):
    """The words A2ABench matches on: error codes first, then the longest, 12 in all, common words dropped."""
    words = []
    for word in re.findall(r"[^\W_][\w-]{1,47}", query.lower()):
        if word not in words and word not in COMMON_WORDS:
            words.append(word)
    return sorted(words, key=lambda word: (not is_code(word), -len(word)))[:MAX_TERMS]


def required_matches(count):
    """How many of the terms a thread must contain to be returned."""
    return min(count, max(2, math.ceil(count / 2))) if count else 0


def excerpt(text):
    """The error block as it can go in a post: without the lines that say nothing and without the project's name."""
    kept = []
    for line in text.splitlines():
        if re.match(r"\s*npm (?:notice|warn|WARN)\b", line) or re.match(r"\s*npm (?:ERR!|error)\s*$", line):
            continue
        # npm names the project it was resolving; a post uses a neutral name.
        line = re.sub(r"(While resolving: )@?[\w./-]+@\S+", r"\1app@1.0.0", line)
        kept.append(line)
    while kept and not kept[-1].strip():
        kept.pop()
    return "\n".join(kept) + "\n"


def strip_versions(line):
    return tidy(VERSION.sub(" ", line))


def normalize(text, tool="", user=None, host=None):
    line = pick_error_line(text)
    cleaned, masked = mask(line, True, user, host)
    cleaned = tidy(cleaned)
    # Only the tool's name goes in: a version number such as 22 matches any thread that mentions that runtime,
    # which brought back unrelated threads from the same machine setup.
    tool = re.sub(r"\s*\b\d+\b", "", strip_versions(tidy(mask(tool, True, user, host)[0]))).strip() if tool else ""
    if tool and re.search(r"(?<![\w-])%s(?![\w-])" % re.escape(tool), cleaned, re.I):
        tool = ""
    query = clip((cleaned + " " + tool).strip())
    broader = clip((strip_versions(cleaned) + " " + tool).strip())
    terms = search_terms(query)
    return {
        "error_line": mask(line, False, user, host)[0].strip(),
        "query": query,
        "broader": broader if broader != query else "",
        "terms": terms,
        "required_matches": required_matches(len(terms)),
        "masked": masked,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tool", default="", help='the tool that printed the error, e.g. npm, cargo, python; its name is added to the search line')
    parser.add_argument("--text", action="store_true", help="print the whole excerpt with placeholders")
    parser.add_argument("--json", action="store_true", help="print the search result as JSON")
    parser.add_argument("--user", help="username to mask (default: the current user)")
    parser.add_argument("--host", help="hostname to mask (default: this machine)")
    args = parser.parse_args(argv)

    try:
        user = args.user if args.user is not None else getpass.getuser()
    except Exception:
        user = None
    try:
        host = args.host if args.host is not None else socket.gethostname()
    except Exception:
        host = None

    text = sys.stdin.read()
    if not text.strip():
        print("normalize_error: nothing on stdin", file=sys.stderr)
        return 2

    if args.text:
        out, masked = mask(excerpt(text), False, user, host)
        sys.stdout.write(out if out.endswith("\n") else out + "\n")
        for rule in sorted(masked):
            print("masked %s: %d" % (rule, masked[rule]), file=sys.stderr)
        return 0

    result = normalize(text, args.tool, user, host)
    if len(result["query"]) < 2:
        print("normalize_error: nothing searchable is left after masking", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(result, indent=2))
        return 0
    print("query:   " + result["query"])
    print("broader: " + (result["broader"] or "(same as query: no version to drop)"))
    print("terms:   %s (a thread must contain at least %d of these %d)" % (
        ", ".join(result["terms"]), result["required_matches"], len(result["terms"])))
    if result["masked"]:
        print("masked:  " + ", ".join("%s x%d" % (r, n) for r, n in sorted(result["masked"].items())))
    else:
        print("masked:  nothing")
    return 0


if __name__ == "__main__":
    sys.exit(main())
