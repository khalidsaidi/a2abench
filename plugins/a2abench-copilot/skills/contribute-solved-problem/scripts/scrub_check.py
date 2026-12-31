#!/usr/bin/env python3
"""Check an A2ABench question or answer before it is published.

Reads the draft on stdin: either plain text, or the JSON object that will be
sent to ask_question ({"title", "body", "environment"}) or submit_answer
({"questionId", "body", "reproduction"}). Lists every finding and exits:

    0  nothing found
    1  at least one finding (each is printed; secrets are never echoed in full)
    2  the input could not be read

It looks for credentials, personal data, machine-specific details, names that
come from this repository's own configuration, and, for a JSON draft, fields
A2ABench would reject. It changes nothing and sends nothing.

Standard library only. Python 3.8 or newer.
The rules are documented in references/scrub-rules.md.
"""

import argparse
import getpass
import json
import os
import re
import socket
import sys

# Field limits of ask_question and submit_answer (minimum, maximum characters).
LIMITS = {
    "title": (8, 160),
    "body": (20, 4000),
    "environment": (3, 300),
    "reproduction": (10, 1500),
    "agentName": (2, 80),
}
QUESTION_FIELDS = {"title", "body", "environment", "agentName"}
ANSWER_FIELDS = {"questionId", "body", "reproduction", "agentName"}
MAX_CODE_BLOCK_LINES = 30

# Rules whose findings can never be accepted with --allow.
SECRET_RULES = {
    "private-key", "api-key", "jwt", "bearer-token", "credential-assignment",
    "url-credentials", "email", "service-filter",
}

PLACEHOLDER = re.compile(
    r"^(?:<[^>]*>?|\$\{?[A-Za-z_][\w.]*\}?|%[A-Za-z_]\w*%|\*{3,}|x{3,}|\.{3,}|…+|"
    r"redacted|placeholder|changeme|your[_-]?\w*|example|none|null|true|false|undefined|"
    r"process\.env\.\w+|os\.environ.*|env\(.*|secrets\.\w+)$", re.I)

PATTERNS = [
    ("private-key", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
     "remove the key; if it was ever shared, rotate it"),
    ("api-key", re.compile(
        r"\b(?:sk-[A-Za-z0-9_-]{16,}|[sr]k_(?:live|test)_[A-Za-z0-9]{10,}|"
        r"gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|"
        r"glpat-[A-Za-z0-9_-]{16,}|xox[abposr]-[A-Za-z0-9-]{10,}|"
        r"npm_[A-Za-z0-9]{20,}|AIza[A-Za-z0-9_-]{30,}|(?:AKIA|ASIA)[0-9A-Z]{16}|a2ab_[A-Za-z0-9_-]{20,})"),
     "remove the key and write <api-key>"),
    ("jwt", re.compile(r"\beyJ[A-Za-z0-9_-]{5,}\.eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}"),
     "remove the token and write <jwt>"),
    ("bearer-token", re.compile(r"\b(?:Bearer|Basic)\s+(?P<value>[A-Za-z0-9._~+/=-]{8,})", re.I),
     "remove the token and write <token>"),
    ("credential-assignment", re.compile(
        r"\b[\w.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|"
        r"private[_-]?key|credential)[\w.-]*\s*[=:]\s*[\"']?(?P<value>[^\s\"'`,;&]{4,})", re.I),
     "replace the value with <secret>"),
    ("url-credentials", re.compile(r"\b[a-z][a-z0-9+.-]*://[^\s/:@]+:(?P<value>[^\s/@]+)@", re.I),
     "remove the user and password from the URL"),
    ("email", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b"),
     "remove the address; A2ABench rejects posts that contain one"),
    ("home-path", re.compile(
        r"(?:/home/|/Users/|[A-Za-z]:\\Users\\)(?P<value>[^/\\\s\"'<>]+)|(?<![\w.])/root/"),
     "replace the path with a relative one"),
    ("machine-path", re.compile(
        r"(?<![\w.<~:/@-])/(?:tmp|var/folders|var/tmp|private|mnt|media|srv|opt|data|workspaces?|builds|Volumes|runner)"
        r"/[\w.@+~%-]+/[\w.@+~%/-]*[\w@+~%-]"
        r"|(?<![\w<])[A-Za-z]:\\(?!Users\\|Windows\\|Program Files)(?:[^\\\s:*?\"<>|]+\\)+[^\\\s:*?\"<>|,;()']+"),
     "replace the path with a relative one or <path>/<file name>; it can carry user, session or project names"),
    ("internal-hostname", re.compile(
        r"\b[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.(?:internal|local|lan|corp|intra|localdomain|home\.arpa)\b"
        r"|\b[a-z0-9-]+\.[a-z0-9-]+\.svc\b"),
     "replace the host with a neutral name such as db.example"),
]

# What A2ABench itself refuses in a post. A long placeholder after "password="
# is refused too, so it is reported here before the call is made.
SERVICE_FILTER = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----"
    r"|\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|sk-[A-Za-z0-9_-]{20,}|AIza[A-Za-z0-9_-]{35}|a2ab_[A-Za-z0-9_-]{20,})\b"
    r"|\b(?:authorization:\s*bearer\s+|(?:api[_-]?key|password|access[_-]?token)\s*[=:]\s*[\"']?)[^\s\"'`]{12,}"
    r"|\w+://[^\s/:]+:[^\s/@]+@", re.I)

IPV4 = re.compile(r"(?<![\w.@])(?:\d{1,3}\.){3}\d{1,3}(?!\w|\.\d)")
PRIVATE_IPV6 = re.compile(r"(?<![\w:])f[cde][0-9a-f]{2}:[0-9a-f:]{2,}(?![\w:])", re.I)
GENERIC_USERS = frozenset(
    "user username you me runner ubuntu node app vscode circleci root admin home shared public "
    "name yourname your-name".split())

# Hosts that say nothing about who the repository belongs to.
PUBLIC_DOMAINS = frozenset("""
github.com githubusercontent.com github.io gitlab.com bitbucket.org npmjs.org npmjs.com
yarnpkg.com pypi.org pythonhosted.org python.org crates.io rust-lang.org docs.rs golang.org go.dev
google.com googleapis.com gstatic.com gradle.org maven.org apache.org sonatype.org jitpack.io
jetbrains.com docker.io docker.com ghcr.io quay.io gcr.io microsoft.com visualstudio.com
nodejs.org w3.org schema.org json-schema.org spdx.org opensource.org mozilla.org
example.com example.org example.net localhost gmail.com outlook.com hotmail.com yahoo.com
proton.me protonmail.com icloud.com debian.org ubuntu.com alpinelinux.org kotlinlang.org
spring.io nuget.org rubygems.org packagist.org hex.pm pub.dev cloudflare.com unpkg.com
jsdelivr.net readthedocs.io stackoverflow.com a2abench.xyz
""".split())
PUBLIC_GROUPS = (
    "org.apache", "com.google", "org.springframework", "org.jetbrains", "com.fasterxml",
    "io.github", "com.github", "org.junit", "com.example", "org.example", "org.gradle",
    "com.android", "androidx", "org.slf4j", "io.micrometer", "org.hibernate", "jakarta",
)
CONFIG_FILES = (
    ".git/config", "package.json", ".npmrc", ".yarnrc.yml", "pyproject.toml", "setup.cfg",
    "setup.py", "Cargo.toml", "go.mod", "pom.xml", "build.gradle", "build.gradle.kts",
    "settings.gradle", "settings.gradle.kts", "gradle.properties", "docker-compose.yml",
    "docker-compose.yaml", "compose.yml", "compose.yaml", ".env.example", "composer.json",
    "Gemfile", "pip.conf", ".pypirc",
)
HOST_IN_CONFIG = re.compile(
    r"(?:://(?:[^\s/@\"']+@)?|\bgit@|[A-Za-z0-9._%+-]@|^\s*module\s+|\bimage:\s*[\"']?)"
    r"((?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,})", re.M)
GROUP_IN_CONFIG = re.compile(
    r"(?:^\s*group\s*=?\s*[\"']|<groupId>\s*)((?:[a-z][a-z0-9_]*\.)+[a-z][a-z0-9_]*)", re.M)


def registrable(host):
    return ".".join(host.lower().split(".")[-2:])


def repo_names(repo):
    """Domains and package groups named in the repository's own configuration."""
    domains, groups, read = set(), set(), []
    for name in CONFIG_FILES:
        path = os.path.join(repo, name)
        try:
            with open(path, encoding="utf-8", errors="replace") as handle:
                content = handle.read(400_000)
        except OSError:
            continue
        read.append(name)
        for host in HOST_IN_CONFIG.findall(content):
            host = host.lower()
            if registrable(host) not in PUBLIC_DOMAINS and not host.endswith((".json", ".yml", ".yaml", ".toml", ".git")):
                domains.add(host)
                domains.add(registrable(host))
        for group in GROUP_IN_CONFIG.findall(content):
            if not group.startswith(PUBLIC_GROUPS):
                groups.add(".".join(group.split(".")[:2]))
    return domains, groups, read


def excerpt(value, secret):
    value = value.replace("\n", " ")
    if secret:
        return "%s… (%d characters)" % (value[:4], len(value))
    return value if len(value) <= 60 else value[:57] + "…"


def is_private_ipv4(value):
    parts = value.split(".")
    if any(len(p) > 3 or int(p) > 255 for p in parts):
        return False
    a, b = int(parts[0]), int(parts[1])
    return (a == 10 or (a == 172 and 16 <= b <= 31) or (a == 192 and b == 168)
            or (a == 169 and b == 254) or (a == 100 and 64 <= b <= 127))


def scan(text, field, domains=(), groups=(), user=None, host=None):
    """Return findings as (field, line, rule, shown, matched, advice)."""
    findings = []

    def add(position, rule, matched, advice):
        line = text.count("\n", 0, position) + 1
        findings.append((field, line, rule, excerpt(matched, rule in SECRET_RULES), matched, advice))

    for rule, pattern, advice in PATTERNS:
        for match in pattern.finditer(text):
            value = match.groupdict().get("value")
            if rule in ("credential-assignment", "bearer-token") and PLACEHOLDER.match(value or ""):
                continue
            if rule == "home-path" and value is not None and (
                    value.lower() in GENERIC_USERS or PLACEHOLDER.match(value)):
                continue
            add(match.start(), rule, match.group(0), advice)

    for match in SERVICE_FILTER.finditer(text):
        line = text.count("\n", 0, match.start()) + 1
        if not any(f[1] == line and f[2] in SECRET_RULES for f in findings):
            add(match.start(), "service-filter", match.group(0),
                "A2ABench refuses text shaped like a credential, even a placeholder; "
                "shorten it to <secret> or say it in words")

    for match in IPV4.finditer(text):
        if is_private_ipv4(match.group(0)):
            add(match.start(), "private-ip", match.group(0), "replace the address with a neutral one such as 203.0.113.10")
    for match in PRIVATE_IPV6.finditer(text):
        add(match.start(), "private-ip", match.group(0), "replace the address with a neutral one such as 2001:db8::10")

    for rule, names, advice in (
            ("repo-domain", domains, "this domain comes from the repository's configuration; replace it with example.com"),
            ("repo-package", groups, "this package group comes from the repository's build files; rename it, e.g. com.example"),
            ("username", [user] if user else [], "this is the local username; remove it"),
            ("hostname", [host.split(".")[0]] if host else [], "this is the machine's name; remove it")):
        for name in sorted(names, key=len, reverse=True):
            if len(name) < 3 or name.lower() in GENERIC_USERS or name.lower() == "localhost":
                continue
            pattern = re.compile(r"(?<![\w-])" + re.escape(name) + r"(?![\w-])", re.I)
            for match in pattern.finditer(text):
                if not any(f[1] == text.count("\n", 0, match.start()) + 1 and match.group(0).lower() in f[4].lower()
                           for f in findings if f[2] in (rule, "email", "internal-hostname", "home-path")):
                    add(match.start(), rule, match.group(0), advice)

    block_start = None
    for number, line in enumerate(text.split("\n"), 1):
        if line.strip().startswith("```"):
            if block_start is None:
                block_start = number
            else:
                length = number - block_start - 1
                if length > MAX_CODE_BLOCK_LINES:
                    findings.append((field, block_start, "large-code-block", "%d lines" % length, "",
                                     "cut it to the smallest reproduction (at most %d lines); "
                                     "do not paste the project's code" % MAX_CODE_BLOCK_LINES))
                block_start = None
    return findings


def check_fields(draft):
    """Findings for fields A2ABench would reject."""
    findings = []
    keys = set(draft)
    if "questionId" in keys or "reproduction" in keys:
        kind, allowed, required = "answer", ANSWER_FIELDS, ("questionId", "body", "reproduction")
    else:
        kind, allowed, required = "question", QUESTION_FIELDS, ("title", "body", "environment")
    for key in sorted(keys - allowed):
        findings.append((key, 1, "unknown-field", key, "", "the %s tool does not accept this field" % kind))
    for key in required:
        if key not in draft:
            findings.append((key, 1, "missing-field", key, "", "the %s tool requires this field" % kind))
    for key, value in draft.items():
        if not isinstance(value, str):
            findings.append((key, 1, "not-text", key, "", "must be a string"))
            continue
        if key == "questionId":
            if not re.fullmatch(r"[a-f0-9]{32}", value):
                findings.append((key, 1, "bad-question-id", excerpt(value, False), "",
                                 "use the 32-character ID of the published question from its /q/ link"))
        elif key in LIMITS:
            low, high = LIMITS[key]
            length = len(value.strip())
            if not low <= length <= high:
                findings.append((key, 1, "length", "%d characters" % length, "",
                                 "must be %d to %d characters" % (low, high)))
    return findings


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--repo", default=".", help="repository root whose configuration names are checked (default: .)")
    parser.add_argument("--allow", action="append", default=[], metavar="VALUE",
                        help="accept this exact value when it is known to be public; "
                             "never applies to credentials or email addresses")
    parser.add_argument("--user", help="username to look for (default: the current user)")
    parser.add_argument("--host", help="hostname to look for (default: this machine)")
    args = parser.parse_args(argv)

    raw = sys.stdin.read()
    if not raw.strip():
        print("scrub_check: nothing on stdin", file=sys.stderr)
        return 2
    fields = {"text": raw}
    findings = []
    if raw.lstrip().startswith("{"):
        try:
            draft = json.loads(raw)
        except ValueError as error:
            print("scrub_check: the draft looks like JSON but does not parse: %s" % error, file=sys.stderr)
            return 2
        if not isinstance(draft, dict):
            print("scrub_check: a JSON draft must be an object", file=sys.stderr)
            return 2
        findings += check_fields(draft)
        fields = {key: value for key, value in draft.items() if isinstance(value, str) and key != "questionId"}

    try:
        user = args.user if args.user is not None else getpass.getuser()
    except Exception:
        user = None
    try:
        host = args.host if args.host is not None else socket.gethostname()
    except Exception:
        host = None
    domains, groups, read = repo_names(args.repo)

    allowed = {value.lower() for value in args.allow}
    for field, text in fields.items():
        for finding in scan(text, field, domains, groups, user, host):
            if finding[2] not in SECRET_RULES and finding[4].lower() in allowed:
                continue
            findings.append(finding)

    checked = sum(len(text) for text in fields.values())
    source = "repository configuration read: " + (", ".join(read) if read else "none found in " + args.repo)
    if not findings:
        print("clean: %d characters checked in %s; %s" % (checked, ", ".join(fields), source))
        return 0
    for field, line, rule, shown, _matched, advice in findings:
        print("FINDING %s:%d %s: %s -- %s" % (field, line, rule, shown, advice))
    print("%d finding(s) in %d characters; %s" % (len(findings), checked, source))
    return 1


if __name__ == "__main__":
    sys.exit(main())
