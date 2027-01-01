"""Tests for normalize_error.py. Run: python3 -m unittest discover -s plugins/a2abench-copilot/tests"""

import importlib.util
import json
import pathlib
import subprocess
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "skills" / "debug-with-prior-fixes" / "scripts" / "normalize_error.py"
COPY = ROOT / "skills" / "contribute-solved-problem" / "scripts" / "normalize_error.py"
FIXTURES = pathlib.Path(__file__).resolve().parent / "fixtures"

spec = importlib.util.spec_from_file_location("normalize_error", SCRIPT)
ne = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ne)

# Secret-shaped values are assembled here so that no fixture file contains one.
GITHUB_TOKEN = "ghp_" + "a1B2c3D4e5" * 4
OPENAI_KEY = "sk-" + "proj-" + "Zx9Yw8Vu7T" * 3
AWS_KEY_ID = "AKIA" + "IOSFODNN7EXAMPLE"
JWT = ".".join(["eyJ" + "hbGciOiJIUzI1NiJ9", "eyJ" + "zdWIiOiIxMjM0NTYifQ", "SflKxwRJSMeKKF2QT4fwpM"])


def fixture(name):
    return (FIXTURES / name).read_text(encoding="utf-8")


def normalize(text, tool=""):
    return ne.normalize(text, tool, user="alice", host="buildbox")


class ErrorLineFixtures(unittest.TestCase):
    def test_node_keeps_package_and_drops_home_paths(self):
        result = normalize(fixture("node_module_not_found.txt"), "node 22.11.0")
        self.assertEqual(
            result["query"],
            "Error [ERR_MODULE_NOT_FOUND]: Cannot find package '@nestjs/core' imported from node")
        # The tool's version is left out: it matched any thread from the same runtime.
        self.assertEqual(result["broader"], "")
        self.assertEqual(result["masked"], {"home-path": 2, "line-number": 1})
        self.assertNotIn("alice", result["query"])
        self.assertNotIn("acme", result["query"])

    def test_npm_joins_code_and_message(self):
        result = normalize(fixture("npm_eresolve.txt"))
        # The two packages in conflict tell this failure from every other ERESOLVE; the project's name stays out.
        self.assertEqual(result["query"], "npm ERR! code ERESOLVE ERESOLVE unable to resolve dependency tree peer react from react-beautiful-dnd")
        self.assertNotIn("acme", result["query"])
        self.assertEqual(normalize(fixture("npm_eresolve.txt"), "npm 10.9.8")["query"], result["query"], "npm is already in the line")

    def test_python_takes_the_exception_not_a_frame(self):
        result = normalize(fixture("python_traceback.txt"), "python 3.12")
        self.assertEqual(result["query"], "ModuleNotFoundError: No module named 'psycopg2' python")
        self.assertEqual(result["broader"], "")

    def test_rust_takes_the_coded_error(self):
        result = normalize(fixture("rust_mismatched_types.txt"))
        self.assertEqual(result["query"], "error[E0308]: mismatched types")
        self.assertEqual(result["terms"], ["e0308", "mismatched", "error", "types"])
        self.assertEqual(result["required_matches"], 2)

    def test_rust_panic_joins_the_message_and_drops_the_location(self):
        text = "thread 'main' panicked at src/main.rs:5:10:\ncalled `Option::unwrap()` on a `None` value\n"
        self.assertEqual(
            normalize(text)["query"],
            "thread 'main' panicked at: called `Option::unwrap()` on a `None` value")

    def test_gradle_takes_task_and_deepest_cause(self):
        result = normalize(fixture("gradle_dependency.txt"), "gradle 8.10")
        self.assertEqual(
            result["query"],
            "Execution failed for task ':app:compileJava'. Could not find com.squareup.okhttp3:okhttp:4.12.9. gradle")
        self.assertEqual(
            result["broader"],
            "Execution failed for task ':app:compileJava'. Could not find com.squareup.okhttp3:okhttp. gradle")

    def test_docker_keeps_the_system_path_and_drops_the_digest(self):
        result = normalize(fixture("docker_build.txt"))
        self.assertEqual(
            result["query"],
            'ERROR: failed to solve: process "/bin/sh -c npm ci" did not complete successfully: exit code: 1')

    def test_typescript_windows_path(self):
        text = r'C:\Users\Alice\proj\src\app.ts(12,34): error TS2307: Cannot find module "zod" or its corresponding type declarations.'
        result = normalize(text)
        self.assertEqual(
            result["query"],
            'error TS2307: Cannot find module "zod" or its corresponding type declarations.')
        self.assertEqual(result["masked"], {"home-path": 1, "line-number": 1})


class Masking(unittest.TestCase):
    def text(self, value):
        return ne.mask(value, False, "alice", "buildbox")

    def test_secrets_are_replaced(self):
        cases = {
            "bearer-token": "Authorization: Bearer abcdefgh12345678",
            "api-key": "auth failed for %s and %s and %s" % (GITHUB_TOKEN, OPENAI_KEY, AWS_KEY_ID),
            "jwt": "invalid signature for " + JWT,
            "credential-assignment": "DB_PASSWORD=Sup3rS3cretValue failed",
            "url-credentials": "could not connect to postgres://admin:hunter22@db:5432/app",
            "email": "commit by dev.person@acme-corp.com rejected",
            "private-key": "-----BEGIN RSA PRIVATE KEY-----\nMIIEow\n-----END RSA PRIVATE KEY-----",
        }
        for rule, value in cases.items():
            with self.subTest(rule=rule):
                out, masked = self.text(value)
                self.assertIn(rule, masked)
                for secret in (GITHUB_TOKEN, OPENAI_KEY, AWS_KEY_ID, JWT, "Sup3rS3cretValue",
                               "hunter22", "dev.person", "MIIEow", "abcdefgh12345678"):
                    self.assertNotIn(secret, out)
        self.assertEqual(self.text(cases["api-key"])[1]["api-key"], 3)

    def test_secrets_never_reach_the_search_line(self):
        line = "Error: 401 from https://api.example.com token=%s Bearer %s user dev@acme-corp.com" % (
            OPENAI_KEY, GITHUB_TOKEN)
        result = normalize(line)
        for secret in (OPENAI_KEY, GITHUB_TOKEN, "dev@acme-corp.com", "acme-corp"):
            self.assertNotIn(secret, result["query"])
            self.assertNotIn(secret, json.dumps(result["terms"]))

    def test_volatile_fragments(self):
        out, masked = self.text(
            "2026-11-30T09:14:02.511Z req 3f2504e0-4f89-11d3-9a0c-0305e82c3301 commit 9fceb02 "
            "from 10.4.0.17 to db01.prod.internal ptr 0x7ffd1234abcd at src/app.ts:14:2 on buildbox")
        self.assertEqual(
            out,
            "<time> req <uuid> commit <hash> from <ip> to <internal-host> ptr <address> at src/app.ts:<n> on <hostname>")
        self.assertEqual(set(masked), {
            "timestamp", "uuid", "hex-hash", "ip-address", "internal-host", "pointer", "line-number", "hostname"})

    def test_what_is_kept(self):
        for kept in ("connect ECONNREFUSED 127.0.0.1:5432", "HRESULT 0x80070005", "react@18.3.1",
                     "std::io::Error", "exit code 137", "TS2307", "E0308", "/usr/bin/env: 'node'"):
            with self.subTest(kept=kept):
                self.assertEqual(ne.mask(kept, True, "alice", "buildbox"), (kept, {}))

    def test_username_from_a_home_path_is_masked_everywhere(self):
        out, masked = ne.mask("/Users/priya/app/x.py failed for user priya", False, None, None)
        self.assertEqual(out, "<path>/x.py failed for user <username>")
        self.assertEqual(masked, {"home-path": 1, "username": 1})

    def test_text_mode_keeps_system_paths(self):
        out, _ = self.text("/usr/lib/node_modules/typescript/lib/tsc.js:5:1 and /etc/hosts")
        self.assertEqual(out, "/usr/lib/node_modules/typescript/lib/tsc.js:<n> and /etc/hosts")


class SearchRules(unittest.TestCase):
    def test_query_is_clipped_to_the_search_limit(self):
        result = normalize("Error: " + "something went wrong while frobnicating " * 20)
        self.assertLessEqual(len(result["query"]), 240)
        self.assertFalse(result["query"].endswith(" "))

    def test_terms_follow_the_service(self):
        # Twelve longest words, common words dropped, two-character minimum.
        terms = ne.search_terms("The request to a Ragmap MCP endpoint returns HTTP 406 with these headers")
        self.assertEqual(terms, ["endpoint", "request", "returns", "headers", "ragmap", "http", "mcp", "406"])
        self.assertEqual(len(ne.search_terms(" ".join("word%02d" % n for n in range(30)))), 12)

    def test_required_matches(self):
        self.assertEqual([ne.required_matches(n) for n in (0, 1, 2, 3, 6, 7, 12)], [0, 1, 2, 2, 3, 4, 6])

    def test_broader_is_empty_when_there_is_no_version(self):
        self.assertEqual(normalize("error[E0308]: mismatched types")["broader"], "")


class CommandLine(unittest.TestCase):
    def test_text_mode_masks_machine_paths_outside_home(self):
        line = "Error [ERR_MODULE_NOT_FOUND]: Cannot find module /tmp/build-7f3a/acme-billing/lib/greet imported from ./index.js and /usr/bin/env"
        done = self.run_script(SCRIPT, line, "--text")
        self.assertEqual(done.returncode, 0)
        self.assertIn("<path>/greet", done.stdout)
        self.assertNotIn("acme-billing", done.stdout)
        self.assertIn("./index.js", done.stdout)
        self.assertIn("/usr/bin/env", done.stdout)

    def run_script(self, script, text, *args):
        return subprocess.run(
            [sys.executable, str(script), "--user", "alice", "--host", "buildbox", *args],
            input=text, capture_output=True, text=True)

    def test_text_is_ready_for_a_post(self):
        done = self.run_script(SCRIPT, fixture("npm_eresolve.txt") + "npm notice New minor version of npm available\n", "--text")
        self.assertEqual(done.returncode, 0)
        self.assertNotIn("acme", done.stdout)
        self.assertNotIn("npm notice", done.stdout)
        self.assertNotIn("09_14", done.stdout)
        self.assertIn("While resolving: app@1.0.0", done.stdout)
        self.assertIn('peer react@"^16.8.5 || ^17.0.0" from react-beautiful-dnd@13.1.0', done.stdout)
        self.assertNotIn("npm ERR!\n", done.stdout)

    def test_default_output(self):
        done = self.run_script(SCRIPT, fixture("python_traceback.txt"), "--tool", "python 3.12")
        self.assertEqual(done.returncode, 0)
        self.assertEqual(done.stdout.splitlines(), [
            "query:   ModuleNotFoundError: No module named 'psycopg2' python",
            "broader: (same as query: no version to drop)",
            "terms:   modulenotfounderror, psycopg2, module, python, named "
            "(a thread must contain at least 3 of these 5)",
            "masked:  nothing",
        ])

    def test_json_output(self):
        done = self.run_script(SCRIPT, fixture("rust_mismatched_types.txt"), "--json")
        self.assertEqual(json.loads(done.stdout)["query"], "error[E0308]: mismatched types")

    def test_text_output_masks_the_whole_excerpt(self):
        done = self.run_script(SCRIPT, fixture("python_traceback.txt"), "--text")
        self.assertEqual(done.returncode, 0)
        self.assertNotIn("alice", done.stdout)
        self.assertNotIn("buildbox", done.stdout)
        self.assertIn('File "<path>/run.py", line <n>, in <module>', done.stdout)
        self.assertIn("masked home-path: 4", done.stderr)

    def test_empty_input_is_an_error(self):
        self.assertEqual(self.run_script(SCRIPT, "  \n").returncode, 2)

    def test_nothing_left_after_masking(self):
        self.assertEqual(self.run_script(SCRIPT, GITHUB_TOKEN).returncode, 1)

    def test_both_skills_ship_the_same_script(self):
        self.assertEqual(SCRIPT.read_bytes(), COPY.read_bytes())


if __name__ == "__main__":
    unittest.main()
