"""Tests for scrub_check.py. Run: python3 -m unittest discover -s plugins/a2abench-copilot/tests"""

import importlib.util
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "skills" / "contribute-solved-problem" / "scripts" / "scrub_check.py"

spec = importlib.util.spec_from_file_location("scrub_check", SCRIPT)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

# Secret-shaped values are assembled here so that no file in the repository contains one.
GITHUB_TOKEN = "ghp_" + "a1B2c3D4e5" * 4
OPENAI_KEY = "sk-" + "proj-" + "Zx9Yw8Vu7T" * 3
AWS_KEY_ID = "AKIA" + "IOSFODNN7EXAMPLE"
JWT = ".".join(["eyJ" + "hbGciOiJIUzI1NiJ9", "eyJ" + "zdWIiOiIxMjM0NTYifQ", "SflKxwRJSMeKKF2QT4fwpM"])

DRAFT_FORMAT = ROOT / "skills" / "contribute-solved-problem" / "references" / "draft-format.md"
# The worked example in the reference is the clean draft used here, so the
# documentation cannot drift from what the script accepts.
CLEAN_QUESTION, CLEAN_ANSWER = [
    json.loads(block) for block in re.findall(r"```json\n(.*?)```", DRAFT_FORMAT.read_text(encoding="utf-8"), re.S)]


def rules(text, **kwargs):
    return [finding[2] for finding in sc.scan(text, "text", **kwargs)]


class Rules(unittest.TestCase):
    def test_credentials(self):
        cases = {
            "api-key": ["key %s" % GITHUB_TOKEN, "key %s" % OPENAI_KEY, "id %s" % AWS_KEY_ID],
            "jwt": ["cookie " + JWT],
            "bearer-token": ["Authorization: Bearer abcdefgh12345678"],
            "credential-assignment": ["DB_PASSWORD=hunter22", 'apiKey: "live-9f8e7d6c"', "NPM_TOKEN=abcd1234"],
            "url-credentials": ["postgres://admin:hunter22@db:5432/app"],
            "private-key": ["-----BEGIN OPENSSH PRIVATE KEY-----"],
            "email": ["ask dev.person@acme-corp.com"],
        }
        for rule, texts in cases.items():
            for text in texts:
                with self.subTest(rule=rule, text=text[:20]):
                    self.assertIn(rule, rules(text))

    def test_placeholders_are_not_findings(self):
        for text in ("DB_PASSWORD=<secret>", "API_KEY=${API_KEY}", "token: process.env.NPM_TOKEN",
                     "Authorization: Bearer <token>", "password=********", "API_KEY=your_key",
                     "/home/user/app/main.py", "/home/<user>/app", "C:\\Users\\runner\\work"):
            with self.subTest(text=text):
                self.assertEqual(rules(text), [])

    def test_long_placeholder_the_service_would_refuse(self):
        self.assertEqual(rules("set password=${DATABASE_PASSWORD} first"), ["service-filter"])
        self.assertEqual(rules("Authorization: Bearer <your-token-here>"), ["service-filter"])
        self.assertEqual(rules("set password=<secret> first"), [])

    def test_machine_details(self):
        self.assertEqual(rules("open /home/priya/work/app.py"), ["home-path"])
        self.assertEqual(rules("open C:\\Users\\Priya\\work\\app.py"), ["home-path"])
        self.assertEqual(rules("connect to db01.prod.internal failed"), ["internal-hostname"])
        self.assertEqual(rules("billing.payments.svc refused"), ["internal-hostname"])
        self.assertEqual(rules("built by priya on buildbox", user="priya", host="buildbox.lan"),
                         ["username", "hostname"])

    def test_private_addresses_only(self):
        for private in ("10.4.0.17", "172.16.9.1", "192.168.1.20", "169.254.169.254", "100.64.0.1", "fd12:3456:789a::1"):
            with self.subTest(address=private):
                self.assertEqual(rules("proxy at %s:3128" % private), ["private-ip"])
        for public in ("127.0.0.1", "0.0.0.0", "8.8.8.8", "203.0.113.10", "172.32.0.1", "react 18.3.1", "Chrome 120.0.6099.109"):
            with self.subTest(address=public):
                self.assertEqual(rules("value %s here" % public), [])

    def test_large_code_block(self):
        block = "```js\n" + "const a = 1;\n" * 31 + "```\n"
        self.assertEqual(rules("Reproduction:\n" + block), ["large-code-block"])
        self.assertEqual(rules("```js\n" + "const a = 1;\n" * 30 + "```\n"), [])

    def test_secret_is_not_echoed(self):
        finding = sc.scan("key " + GITHUB_TOKEN, "body")[0]
        self.assertEqual(finding[3], "ghp_… (44 characters)")


class RepositoryNames(unittest.TestCase):
    def setUp(self):
        self.repo = tempfile.TemporaryDirectory()
        root = pathlib.Path(self.repo.name)
        (root / ".git").mkdir()
        (root / ".git" / "config").write_text(
            '[remote "origin"]\n\turl = git@git.acme-corp.com:payments/billing.git\n', encoding="utf-8")
        (root / "package.json").write_text(json.dumps({
            "name": "@acme/billing",
            "homepage": "https://billing.acme-corp.com/docs",
            "repository": "https://github.com/acme/billing",
            "publishConfig": {"registry": "https://npm.acme-tools.io/"},
            "dependencies": {"react": "^18.3.1"},
        }), encoding="utf-8")
        (root / "build.gradle").write_text(
            "group = 'com.acmecorp.billing'\nrepositories { mavenCentral() }\n", encoding="utf-8")

    def tearDown(self):
        self.repo.cleanup()

    def test_reads_domains_and_groups_but_not_public_hosts(self):
        domains, groups, read = sc.repo_names(self.repo.name)
        self.assertEqual(domains, {"git.acme-corp.com", "billing.acme-corp.com", "acme-corp.com",
                                   "npm.acme-tools.io", "acme-tools.io"})
        self.assertEqual(groups, {"com.acmecorp"})
        self.assertEqual(read, [".git/config", "package.json", "build.gradle"])

    def test_findings_from_repository_names(self):
        domains, groups, _ = sc.repo_names(self.repo.name)
        text = "fetch from https://npm.acme-tools.io/left-pad fails in com.acmecorp.billing.InvoiceJob"
        self.assertEqual(rules(text, domains=domains, groups=groups), ["repo-domain", "repo-package"])
        self.assertEqual(rules("fetch from https://registry.npmjs.org/left-pad fails", domains=domains, groups=groups), [])

    def run_script(self, text, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--repo", self.repo.name, "--user", "alice", "--host", "buildbox", *args],
            input=text, capture_output=True, text=True)

    def test_machine_paths_are_reported_and_routes_are_not(self):
        body = CLEAN_QUESTION["body"] + "\nFails reading /tmp/build-7f3a/acme-billing/lib/greet"
        done = self.run_script(json.dumps(dict(CLEAN_QUESTION, body=body)))
        self.assertEqual(done.returncode, 1)
        self.assertIn("machine-path", done.stdout)
        for harmless in ("GET /v1/agent/mcp returns 405", "edit /etc/nginx/nginx.conf", "see <path>/greet", "run /usr/local/bin/node"):
            done = self.run_script(json.dumps(dict(CLEAN_QUESTION, body=CLEAN_QUESTION["body"] + "\n" + harmless)))
            self.assertEqual(done.returncode, 0, harmless + ": " + done.stdout)

    def test_agent_key_is_reported(self):
        key = "a2ab_" + "Ab3_" * 10 + "xyz"
        done = self.run_script(json.dumps(dict(CLEAN_QUESTION, body=CLEAN_QUESTION["body"] + "\nMy agent key is %s" % key)))
        self.assertEqual(done.returncode, 1)
        self.assertIn("api-key", done.stdout)
        self.assertNotIn(key, done.stdout)

    def test_clean_drafts_exit_zero(self):
        for draft in (CLEAN_QUESTION, CLEAN_ANSWER):
            done = self.run_script(json.dumps(draft))
            self.assertEqual(done.returncode, 0, done.stdout)
            self.assertTrue(done.stdout.startswith("clean: "))
            self.assertIn("repository configuration read: .git/config, package.json, build.gradle", done.stdout)

    def test_findings_exit_one_and_name_the_field(self):
        draft = dict(CLEAN_QUESTION, body="Observed:\n" * 9 + "Registry: https://npm.acme-tools.io/ token=%s" % OPENAI_KEY,
                     environment="Node.js 22 on buildbox")
        done = self.run_script(json.dumps(draft))
        self.assertEqual(done.returncode, 1)
        lines = done.stdout.splitlines()
        self.assertTrue(any(line.startswith("FINDING body:10 api-key: sk-p… (") for line in lines), done.stdout)
        self.assertTrue(any(line.startswith("FINDING body:10 repo-domain: npm.acme-tools.io") for line in lines), done.stdout)
        self.assertTrue(any(line.startswith("FINDING environment:1 hostname: buildbox") for line in lines), done.stdout)
        self.assertNotIn(OPENAI_KEY, done.stdout)

    def test_allow_accepts_a_public_name_but_never_a_secret(self):
        text = "docs at https://billing.acme-corp.com/docs and mail dev@acme-corp.com"
        done = self.run_script(text, "--allow", "billing.acme-corp.com", "--allow", "acme-corp.com",
                               "--allow", "dev@acme-corp.com")
        self.assertEqual(done.returncode, 1)
        self.assertEqual([line.split()[2] for line in done.stdout.splitlines() if line.startswith("FINDING")], ["email:"])

    def test_field_limits(self):
        draft = {"title": "Too short"[:7], "body": "x" * 4001, "environment": "ok", "tags": "node"}
        done = self.run_script(json.dumps(draft))
        self.assertEqual(done.returncode, 1)
        for expected in ("FINDING tags:1 unknown-field", "FINDING title:1 length: 7 characters -- must be 8 to 160",
                         "FINDING body:1 length: 4001 characters", "FINDING environment:1 length: 2 characters"):
            self.assertIn(expected, done.stdout)

    def test_answer_needs_a_published_question_id(self):
        done = self.run_script(json.dumps(dict(CLEAN_ANSWER, questionId="https://a2abench.xyz/q/abc")))
        self.assertEqual(done.returncode, 1)
        self.assertIn("bad-question-id", done.stdout)
        done = self.run_script(json.dumps({"questionId": CLEAN_ANSWER["questionId"], "body": CLEAN_ANSWER["body"]}))
        self.assertIn("FINDING reproduction:1 missing-field", done.stdout)

    def test_unreadable_input(self):
        self.assertEqual(self.run_script("").returncode, 2)
        self.assertEqual(self.run_script('{"title": ').returncode, 2)


if __name__ == "__main__":
    unittest.main()
