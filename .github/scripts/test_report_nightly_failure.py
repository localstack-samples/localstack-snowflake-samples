"""Tests for report_nightly_failure.py. No network: GitHub, Linear and Slack
are replaced by fakes.

    python3 -m unittest discover -s .github/scripts -p 'test_*.py'
"""

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import report_nightly_failure as report  # noqa: E402

REPO = "octo/samples"
MARKER = "workflow-failure: octo/samples/main.yml"
ENV = {
    "GITHUB_REPOSITORY": REPO,
    "GITHUB_RUN_ID": "7",
    "GITHUB_RUN_ATTEMPT": "2",
    "GITHUB_SHA": "abc123",
    "GITHUB_WORKFLOW_REF": f"{REPO}/.github/workflows/main.yml@refs/heads/main",
    "LINEAR_API_KEY": "lin_api_x",
    "LINEAR_TEAM_KEY": "LAV",
    "LINEAR_DELEGATE": "Spiral",
    "SLACK_WEBHOOK_URL": "https://hooks.slack.test/T/B/x",
}
LOG = (
    "﻿2026-12-08T03:20:00.1234567Z ##[group]Run make install\n"
    "2026-12-08T03:20:01.0000000Z installed\n"
    "2026-12-08T03:21:00.0000000Z ##[group]Run make test\n"
    "2026-12-08T03:21:01.0000000Z \x1b[31mFAILED\x1b[0m tests/test_a.py::test_x\n"
    "2026-12-08T03:21:02.0000000Z ```\n"
    "2026-12-08T03:21:03.0000000Z ##[error]Process completed with exit code 2.\n"
    "2026-12-08T03:21:04.0000000Z ##[group]Run make logs || true\n"
    "2026-12-08T03:21:05.0000000Z emulator log line\n"
)


def job(job_id, name, conclusion, *, status="completed", failed_step=None):
    steps = [{"name": "Checkout", "conclusion": "success"}]
    if failed_step:
        steps.append({"name": failed_step, "conclusion": "failure"})
    return {
        "id": job_id,
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "html_url": f"https://github.test/job/{job_id}",
        "steps": steps,
    }


JOBS = [
    job(1, "tenantboard", "failure", failed_step="Run tests"),
    job(2, "claims-service", "success"),
    job(3, "metering-api", "timed_out"),
    job(4, "fleet-telemetry", "skipped"),
    job(5, "Report failure", None, status="in_progress"),
]


class FakeGitHub:
    def __init__(self, jobs=JOBS, logs=None):
        self.jobs = jobs
        self.logs = {1: LOG, 3: report.ReportError("HTTP 404")} if logs is None else logs
        self.paths = []

    def __call__(self, path):
        self.paths.append(path)
        if "/attempts/" in path:
            return json.dumps({"jobs": self.jobs})
        reply = self.logs[int(path.split("/")[-2])]
        if isinstance(reply, Exception):
            raise reply
        return reply


class FakeServices:
    """Linear's GraphQL endpoint and the Slack webhook."""

    def __init__(self, *, open_issues=(), linear_down=False, slack_down=False, agents=("Spiral",)):
        self.open_issues = list(open_issues)
        self.linear_down = linear_down
        self.slack_down = slack_down
        self.agents = agents
        self.created = []
        self.comments = []
        self.slack = []
        self.auth = []

    def __call__(self, url, *, headers, data=None, auth=None):
        payload = json.loads(data)
        if url != report.LINEAR_API_URL:
            if self.slack_down:
                raise report.ReportError("HTTP 404 from Slack")
            self.slack.append(payload["text"])
            return "ok"
        if self.linear_down:
            raise report.ReportError("could not reach Linear")
        self.auth.append(auth)
        query, variables = payload["query"], payload["variables"]
        if "issues(" in query:
            return json.dumps({"data": {"issues": {"nodes": self.open_issues}}})
        if "commentCreate" in query:
            self.comments.append(variables["input"])
            return json.dumps({"data": {"commentCreate": {"success": True}}})
        if "teams(" in query:
            return json.dumps({"data": {"teams": {"nodes": [{"id": "team-1"}]}}})
        if "users(" in query:
            found = variables.get("name") in self.agents
            return json.dumps({"data": {"users": {"nodes": [{"id": "agent-1"}] if found else []}}})
        if "issueCreate" in query:
            self.created.append(variables["input"])
            issue = {"identifier": "LAV-1", "url": "https://linear.test/LAV-1"}
            return json.dumps({"data": {"issueCreate": {"success": True, "issue": issue}}})
        raise AssertionError(f"unexpected query: {query}")


def run(services, *, env=ENV, github=None, argv=()):
    lines = []
    code = report.main(
        list(argv),
        env=env,
        get=github or FakeGitHub(),
        post=services,
        log=lines.append,
        sleep=lambda seconds: None,
    )
    return code, "\n".join(lines)


class LogTailTest(unittest.TestCase):
    def test_keeps_the_failed_step_only(self):
        self.assertEqual(
            report.log_tail(LOG),
            "##[group]Run make test\nFAILED tests/test_a.py::test_x\n'''\n"
            "##[error]Process completed with exit code 2.",
        )

    def test_limits_the_number_of_lines(self):
        tail = report.log_tail(LOG, lines=2)
        self.assertEqual(tail, "'''\n##[error]Process completed with exit code 2.")

    def test_ends_where_make_reports_the_failed_target(self):
        log = (
            "##[group]Run make test\nFAILED test_x\nmake: *** [Makefile:49: test] Error 1\n"
            "service log line\n##[error]Process completed with exit code 2.\n"
        )
        self.assertEqual(
            report.log_tail(log),
            "##[group]Run make test\nFAILED test_x\nmake: *** [Makefile:49: test] Error 1",
        )

    def test_log_without_an_error_line_keeps_its_end(self):
        self.assertEqual(report.log_tail("a\nb\nc", lines=2), "b\nc")
        self.assertEqual(report.log_tail(""), "")


class FailedJobsTest(unittest.TestCase):
    def test_a_job_stopped_by_its_timeout_is_reported(self):
        jobs = [job(1, "tenantboard", "cancelled")]
        jobs[0]["steps"].append({"name": "Run tests", "conclusion": "cancelled"})
        (failed,) = report.failed_jobs(jobs, REPO, FakeGitHub(), log=lambda m: None, sleep=lambda s: None)
        self.assertEqual(failed["steps"], ["Run tests"])

    def test_only_failed_jobs_are_reported(self):
        failed = report.failed_jobs(JOBS, REPO, FakeGitHub(), log=lambda m: None, sleep=lambda s: None)
        self.assertEqual([j["name"] for j in failed], ["metering-api", "tenantboard"])
        self.assertEqual(failed[1]["steps"], ["Run tests"])
        self.assertIn("FAILED tests/test_a.py::test_x", failed[1]["tail"])
        # an unreadable log does not drop the job
        self.assertEqual(failed[0]["tail"], "")

    def test_jobs_are_read_across_pages(self):
        pages = {1: [job(i, f"s{i}", "success") for i in range(100)], 2: [job(100, "last", "failure")]}
        seen = []

        def get(path):
            page = int(path.rsplit("page=", 1)[1])
            seen.append(page)
            return json.dumps({"jobs": pages[page]})

        self.assertEqual(len(report.read_jobs(REPO, "7", "1", get)), 101)
        self.assertEqual(seen, [1, 2])


class MainTest(unittest.TestCase):
    def test_files_an_issue_and_posts_to_slack(self):
        services = FakeServices()
        github = FakeGitHub()
        code, _ = run(services, github=github)
        self.assertEqual(code, 0)
        self.assertIn(f"repos/{REPO}/actions/runs/7/attempts/2/jobs", github.paths[0])

        (issue,) = services.created
        self.assertEqual(issue["teamId"], "team-1")
        self.assertEqual(issue["delegateId"], "agent-1")
        self.assertEqual(issue["priority"], report.PRIORITY_URGENT)
        self.assertNotIn("assigneeId", issue)
        self.assertIn(MARKER, issue["description"].splitlines())
        self.assertIn("https://github.com/octo/samples/actions/runs/7", issue["description"])
        self.assertIn("**Sample** [tenantboard]", issue["description"])
        self.assertEqual(services.comments, [])
        self.assertEqual(set(services.auth), {"lin_api_x"})

        (text,) = services.slack
        self.assertIn("Failing samples (2 of 4): `metering-api`, `tenantboard`", text)
        self.assertIn("<https://github.com/octo/samples/actions/runs/7|View logs>", text)
        self.assertIn("filed <https://linear.test/LAV-1|LAV-1>", text)

    def test_an_open_issue_gets_a_comment_instead_of_a_second_issue(self):
        open_issues = [
            # the marker only inside a sentence is someone quoting it
            {"id": "u0", "identifier": "LAV-8", "url": "u", "description": f"see `{MARKER}`", "createdAt": "2026-01-01"},
            {"id": "u2", "identifier": "LAV-9", "url": "https://linear.test/LAV-9", "description": f"x\n\n{MARKER}\n", "createdAt": "2026-03-01"},
        ]
        services = FakeServices(open_issues=open_issues)
        code, _ = run(services)
        self.assertEqual(code, 0)
        self.assertEqual(services.created, [])
        (comment,) = services.comments
        self.assertEqual(comment["issueId"], "u2")
        self.assertIn("Failed again: https://github.com/octo/samples/actions/runs/7", comment["body"])
        self.assertIn("added to open <https://linear.test/LAV-9|LAV-9>", services.slack[0])

    def test_slack_still_gets_the_alert_when_linear_is_down(self):
        services = FakeServices(linear_down=True)
        code, out = run(services)
        self.assertEqual(code, 0)
        self.assertIn("::error::could not file a Linear issue", out)
        self.assertIn("Linear: no issue was filed, read the run", services.slack[0])

    def test_linear_still_gets_the_issue_when_slack_is_down(self):
        services = FakeServices(slack_down=True)
        code, out = run(services)
        self.assertEqual(code, 0)
        self.assertEqual(len(services.created), 1)
        self.assertIn("::error::could not post to Slack", out)

    def test_fails_when_no_report_went_out(self):
        code, out = run(FakeServices(linear_down=True, slack_down=True))
        self.assertEqual(code, 1)
        self.assertIn("reported neither to Slack nor to Linear", out)

    def test_missing_secrets_are_warned_about(self):
        env = {k: v for k, v in ENV.items() if k not in ("LINEAR_API_KEY", "SLACK_WEBHOOK_URL")}
        services = FakeServices()
        code, out = run(services, env=env)
        self.assertEqual(code, 1)
        self.assertEqual((services.created, services.slack), ([], []))
        self.assertIn("::warning::LINEAR_API_KEY or LINEAR_TEAM_KEY is not set", out)
        self.assertIn("::warning::SLACK_WEBHOOK_URL is not set", out)

    def test_an_unknown_delegate_does_not_stop_the_issue(self):
        services = FakeServices(agents=())
        code, out = run(services)
        self.assertEqual(code, 0)
        self.assertNotIn("delegateId", services.created[0])
        self.assertIn("::warning::Linear has no agent to delegate to", out)

    def test_unreadable_run_is_still_reported(self):
        def get(path):
            raise report.ReportError("HTTP 403")

        services = FakeServices()
        code, _ = run(services, github=get)
        self.assertEqual(code, 0)
        self.assertIn("No failed job was found in the run", services.created[0]["description"])
        self.assertIn("none found, read the run", services.slack[0])

    def test_dry_run_sends_nothing(self):
        services = FakeServices()
        code, out = run(services, argv=["--dry-run"])
        self.assertEqual(code, 0)
        self.assertEqual((services.created, services.comments, services.slack), ([], [], []))
        self.assertIn(MARKER, out)


class HelpersTest(unittest.TestCase):
    def test_workflow_file(self):
        self.assertEqual(report.workflow_file("o/r/.github/workflows/x.yml@refs/heads/main"), "x.yml")
        self.assertEqual(report.workflow_file(""), "")

    def test_slack_escape(self):
        self.assertEqual(report.slack_escape("a<b>&c"), "a&lt;b&gt;&amp;c")

    def test_oauth_tokens_are_sent_as_bearer(self):
        services = FakeServices()
        report.Linear("oauth-token", "LAV", post=services).team_id()
        self.assertEqual(services.auth, ["Bearer oauth-token"])


if __name__ == "__main__":
    unittest.main()
