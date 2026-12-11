#!/usr/bin/env python3
"""Report a failed nightly run of the sample tests to Slack and Linear.

Called by the `report-failure` job of `.github/workflows/main.yml` once the
sample jobs of a scheduled run have finished and at least one failed. It

* reads the failed jobs of this run attempt (one job per sample), with each
  job's failed steps and the end of the failed step's log;
* files one Linear issue for the workflow, or, while an issue it filed
  earlier is still open, comments this run on that one. Its issues carry a
  marker line in the description (`MARKER_PREFIX`), which is how it finds
  them again;
* posts the failing samples, the run link and the Linear issue to Slack.

A missing secret or an outage of one service does not stop the other
report. The script exits non-zero only when neither report went out.

Environment: `LINEAR_API_KEY`, `SLACK_WEBHOOK_URL` and `GH_TOKEN` (a token
with `actions: read`), plus the `GITHUB_*` variables that Actions sets.
`LINEAR_TEAM_KEY`, `LINEAR_DELEGATE` (the name of a Linear agent) and
`LINEAR_ASSIGNEE_EMAIL` say where a new issue goes; each is optional except
the team.

    GH_TOKEN=$(gh auth token) python3 .github/scripts/report_nightly_failure.py \\
        --repo localstack-samples/localstack-snowflake-samples --run-id <id> --dry-run

`--dry-run` reads the run from GitHub and prints both reports without
sending them. Standard library only.
"""

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

GITHUB_API_URL = "https://api.github.com"
LINEAR_API_URL = "https://api.linear.app/graphql"
MARKER_PREFIX = "workflow-failure:"
PRIORITY_URGENT = 1
TAIL_LINES = 40
MAX_LINE_CHARS = 400
# a finished job's log can take a few seconds to become downloadable
LOG_ATTEMPTS = 3
LOG_RETRY_DELAY_S = 10

_TIMESTAMP = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z ?")
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_STEP_EXIT = "##[error]Process completed with exit code"
_STEP_START = "##[group]Run "
_MAKE_ERROR = re.compile(r"^make(\[\d+\])?: \*\*\* ")
# The report job does not run when the run itself was cancelled, so a
# cancelled job is one that its `timeout-minutes` stopped.
_FAILED = ("failure", "timed_out", "cancelled")


class ReportError(Exception):
    """A service refused a request or could not be reached."""


def _request(url, *, headers, data=None, auth=None):
    req = urllib.request.Request(url, data=data, headers=headers)
    if auth:
        # not resent when the server redirects to another host
        req.add_unredirected_header("Authorization", auth)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")[:300]
        raise ReportError(f"HTTP {e.code} from {req.host}: {detail}") from e
    except OSError as e:
        raise ReportError(f"could not reach {req.host}: {e}") from e


# -- GitHub ------------------------------------------------------------------


def github_get(path, token):
    """GET a GitHub REST path. A job's log arrives through a redirect to a
    signed URL on another host, which must not receive the token."""
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    return _request(
        f"{GITHUB_API_URL}/{path}",
        headers=headers,
        auth=f"Bearer {token}" if token else None,
    )


def log_tail(log, lines=TAIL_LINES):
    """The failed step's part of a job log, at most its last `lines` lines,
    without timestamps and colour codes. It ends at the step's exit line, so
    the `if: failure()` steps that follow do not crowd out the failure, or
    earlier at the line where `make` reports the failed target: a sample may
    print the logs of its services after that."""
    # a job log starts with a UTF-8 BOM, which would hide the first timestamp
    rows = [
        _ANSI.sub("", _TIMESTAMP.sub("", row))
        for row in log.removeprefix("\ufeff").splitlines()
    ]
    if not rows:
        return ""
    end = next((i for i, row in enumerate(rows) if row.startswith(_STEP_EXIT)), None)
    if end is None:
        end = max(
            (i for i, row in enumerate(rows) if row.startswith("##[error]")),
            default=len(rows) - 1,
        )
    start = max(
        (i for i, row in enumerate(rows[: end + 1]) if row.startswith(_STEP_START)),
        default=0,
    )
    end = next(
        (i for i in range(start, end + 1) if _MAKE_ERROR.match(rows[i])), end
    )
    tail = rows[max(start, end + 1 - lines) : end + 1]
    # the tail goes into a fenced block of the issue
    return "\n".join(row[:MAX_LINE_CHARS] for row in tail).replace("```", "'''")


def read_jobs(repo, run_id, attempt, get):
    """Every job of the run attempt, across result pages."""
    jobs, page = [], 1
    while True:
        data = json.loads(
            get(
                f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs"
                f"?per_page=100&page={page}"
            )
        )
        batch = data.get("jobs") or []
        jobs += batch
        if len(batch) < 100:
            return jobs
        page += 1


def failed_jobs(jobs, repo, get, *, log=print, sleep=time.sleep):
    """`[{name, url, steps, tail}]` for each finished job that failed or
    ran into its timeout. `tail` is empty when the job's log could not be read."""
    out = []
    for job in jobs:
        if job.get("status") != "completed" or job.get("conclusion") not in _FAILED:
            continue
        steps = [
            step["name"]
            for step in job.get("steps") or []
            if step.get("conclusion") in _FAILED
        ]
        tail = ""
        for attempt_no in range(LOG_ATTEMPTS):
            try:
                tail = log_tail(get(f"repos/{repo}/actions/jobs/{job['id']}/logs"))
                break
            except ReportError as e:
                log(f"could not read the log of job {job['name']!r}: {e}")
                if attempt_no + 1 < LOG_ATTEMPTS:
                    sleep(LOG_RETRY_DELAY_S)
        out.append(
            {
                "name": job["name"],
                "url": job.get("html_url") or "",
                "steps": steps,
                "tail": tail,
            }
        )
    return sorted(out, key=lambda job: job["name"])


# -- rendering ---------------------------------------------------------------


def marker(repo, workflow):
    return f"{MARKER_PREFIX} {repo}/{workflow}"


def render_failures(failed, run_url):
    if not failed:
        return f"No failed job was found in the run. Read it: {run_url}\n"
    parts = []
    for job in failed:
        steps = ", ".join(f"`{s}`" for s in job["steps"]) or "(none recorded)"
        part = f"**Sample** [{job['name']}]({job['url'] or run_url}), failed step: {steps}\n"
        if job["tail"]:
            part += f"\n```\n{job['tail']}\n```\n"
        else:
            part += "\n(The job's log could not be read. Open the job.)\n"
        parts.append(part)
    return "\n".join(parts)


def render_body(title, repo, workflow, run_url, sha, failures):
    return "\n".join(
        [
            f"**{title}** ([{repo}](https://github.com/{repo}), "
            f"`.github/workflows/{workflow}`).\n",
            "The nightly run tests every sample against the newest LocalStack "
            "for Snowflake image. A failure here usually means that the "
            "emulator changed its behavior, less often that a sample or one "
            "of its dependencies broke.\n",
            f"- Run: {run_url}\n- Commit: `{sha}`\n",
            failures,
            "**Done means:** the cause is fixed, in the emulator or in the "
            "sample, and a later nightly run is green.\n",
            "Filed automatically by `.github/scripts/report_nightly_failure.py`. "
            "While this issue is open, later failed nightly runs comment here "
            f"instead of filing another issue.\n\n{marker(repo, workflow)}\n",
        ]
    )


def render_comment(run_url, sha, failures):
    return f"Failed again: {run_url} (commit `{sha}`)\n\n{failures}"


def slack_escape(text):
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def linear_line(filed):
    """The Linear part of the Slack message."""
    if not filed:
        return "no issue was filed, read the run"
    verb = "added to open" if filed["existing"] else "filed"
    if filed.get("url"):
        return f"{verb} <{filed['url']}|{filed['identifier']}>"
    return f"{verb} {filed['identifier']}"


def render_slack(title, failed, total, run_url, filed):
    names = ", ".join(f"`{slack_escape(job['name'])}`" for job in failed)
    of_total = f" of {total}" if total else ""
    lines = [
        f":rotating_light: *{slack_escape(title)}*",
        f"• Failing samples ({len(failed)}{of_total}): {names or 'none found, read the run'}",
        f"• Run: <{run_url}|View logs>",
        f"• Linear: {linear_line(filed)}",
    ]
    return "\n".join(lines)


# -- Linear ------------------------------------------------------------------


class Linear:
    def __init__(self, api_key, team_key, *, post=_request):
        self._api_key = api_key
        self._team_key = team_key
        self._post = post

    def _gql(self, query, variables):
        # a personal API key is sent as it is, an OAuth token needs `Bearer`
        key = self._api_key
        auth = key if key.startswith("lin_api_") else f"Bearer {key}"
        reply = self._post(
            LINEAR_API_URL,
            headers={"Content-Type": "application/json"},
            auth=auth,
            data=json.dumps({"query": query, "variables": variables}).encode(),
        )
        try:
            payload = json.loads(reply)
        except ValueError as e:
            raise ReportError(f"Linear sent an unreadable reply: {e}") from e
        if payload.get("errors"):
            raise ReportError(f"Linear: {json.dumps(payload['errors'])[:300]}")
        return payload.get("data") or {}

    def open_issue_with(self, marker_line):
        """The oldest open team issue whose description has `marker_line` as
        a whole line, or None."""
        data = self._gql(
            "query($team:String!,$text:String!){issues(first:50,"
            "orderBy:createdAt,filter:{team:{key:{eq:$team}},"
            "state:{type:{nin:[\"completed\",\"canceled\",\"duplicate\"]}},"
            "description:{contains:$text}})"
            "{nodes{id identifier url description createdAt}}}",
            {"team": self._team_key, "text": marker_line},
        )
        matches = [
            node
            for node in (data.get("issues") or {}).get("nodes") or []
            if marker_line in (node.get("description") or "").splitlines()
        ]
        return min(matches, key=lambda node: node.get("createdAt") or "", default=None)

    def comment(self, issue_id, body):
        data = self._gql(
            "mutation($input:CommentCreateInput!){commentCreate(input:$input){success}}",
            {"input": {"issueId": issue_id, "body": body}},
        )
        if not (data.get("commentCreate") or {}).get("success"):
            raise ReportError("Linear did not create the comment")

    def team_id(self):
        data = self._gql(
            "query($key:String!){teams(filter:{key:{eq:$key}}){nodes{id}}}",
            {"key": self._team_key},
        )
        nodes = (data.get("teams") or {}).get("nodes") or []
        if not nodes:
            raise ReportError(f"Linear has no team with key {self._team_key!r}")
        return nodes[0]["id"]

    def agent_id(self, name):
        data = self._gql(
            "query($name:String!){users(filter:{app:{eq:true},name:{eq:$name}})"
            "{nodes{id}}}",
            {"name": name},
        )
        nodes = (data.get("users") or {}).get("nodes") or []
        return nodes[0]["id"] if nodes else None

    def member_id(self, email):
        data = self._gql(
            "query($email:String!){users(filter:{email:{eqIgnoreCase:$email},"
            "active:{eq:true},app:{eq:false}}){nodes{id}}}",
            {"email": email},
        )
        nodes = (data.get("users") or {}).get("nodes") or []
        return nodes[0]["id"] if nodes else None

    def create(self, title, body, *, delegate_id=None, assignee_id=None):
        """Create the issue in the team's default state, which is Triage
        where the team uses it."""
        fields = {
            "teamId": self.team_id(),
            "title": title,
            "description": body,
            "priority": PRIORITY_URGENT,
        }
        if delegate_id:
            fields["delegateId"] = delegate_id
        if assignee_id:
            fields["assigneeId"] = assignee_id
        data = self._gql(
            "mutation($input:IssueCreateInput!){issueCreate(input:$input)"
            "{success issue{identifier url}}}",
            {"input": fields},
        )
        created = data.get("issueCreate") or {}
        if not created.get("success") or not created.get("issue"):
            raise ReportError("Linear did not create the issue")
        return created["issue"]


def _owner(lookup, value, what, log):
    """An optional owner's id. An owner that cannot be found must not stop
    the issue from being filed."""
    if not value:
        return None
    try:
        found = lookup(value)
    except ReportError as e:
        log(f"::warning::could not look up the {what} in Linear: {e}")
        return None
    if not found:
        log(f"::warning::Linear has no {what} for the configured value, filing without one")
    return found


def file_issue(linear, title, body, comment, marker_line, *, delegate="", assignee_email="", log=print):
    """File the issue, or comment on the open one that carries the marker.
    Returns `{identifier, url, existing}`, or None when Linear failed."""
    try:
        existing = linear.open_issue_with(marker_line)
        if existing:
            linear.comment(existing["id"], comment)
            log(f"{existing['identifier']} is open, commented this run on it")
            return {
                "identifier": existing["identifier"],
                "url": existing.get("url") or "",
                "existing": True,
            }
        issue = linear.create(
            title,
            body,
            delegate_id=_owner(linear.agent_id, delegate, "agent to delegate to", log),
            assignee_id=_owner(linear.member_id, assignee_email, "member to assign", log),
        )
    except ReportError as e:
        log(f"::error::could not file a Linear issue: {e}")
        return None
    log(f"filed {issue['identifier']}")
    return {"identifier": issue["identifier"], "url": issue.get("url") or "", "existing": False}


# -- Slack -------------------------------------------------------------------


def post_slack(webhook, text, *, post=_request, log=print):
    try:
        post(
            webhook,
            headers={"Content-Type": "application/json"},
            data=json.dumps({"text": text}).encode(),
        )
    except ReportError as e:
        log(f"::error::could not post to Slack: {e}")
        return False
    return True


# -- entry point -------------------------------------------------------------


def workflow_file(workflow_ref):
    """`o/r/.github/workflows/x.yml@refs/heads/main` -> `x.yml`."""
    return workflow_ref.split("@", 1)[0].rsplit("/", 1)[-1]


def main(argv=None, *, env=None, get=None, post=_request, log=print, sleep=time.sleep):
    env = os.environ if env is None else env
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--title", default="Snowflake samples: nightly tests failed")
    parser.add_argument("--repo", default=env.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--run-id", default=env.get("GITHUB_RUN_ID", ""))
    parser.add_argument("--run-attempt", default=env.get("GITHUB_RUN_ATTEMPT") or "1")
    parser.add_argument("--sha", default=env.get("GITHUB_SHA", ""))
    parser.add_argument(
        "--workflow",
        default=workflow_file(env.get("GITHUB_WORKFLOW_REF", "")) or "main.yml",
        help="the workflow file name, part of the marker that finds the open issue",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="print both reports, send neither"
    )
    args = parser.parse_args(argv)
    if not (args.repo and args.run_id):
        parser.error("--repo and --run-id are required outside Actions")

    token = env.get("GH_TOKEN") or env.get("GITHUB_TOKEN") or ""
    get = get or (lambda path: github_get(path, token))
    server = env.get("GITHUB_SERVER_URL") or "https://github.com"
    run_url = f"{server}/{args.repo}/actions/runs/{args.run_id}"

    try:
        jobs = read_jobs(args.repo, args.run_id, args.run_attempt, get)
    except (ReportError, ValueError) as e:
        log(f"::warning::could not read the run's jobs: {e}")
        jobs = []
    # the job that runs this script is still in progress, so it is not counted
    samples = [job for job in jobs if job.get("status") == "completed"]
    failed = failed_jobs(samples, args.repo, get, log=log, sleep=sleep)
    log(f"{len(failed)} of {len(samples)} finished jobs failed")

    failures = render_failures(failed, run_url)
    marker_line = marker(args.repo, args.workflow)
    body = render_body(args.title, args.repo, args.workflow, run_url, args.sha, failures)
    comment = render_comment(run_url, args.sha, failures)

    if args.dry_run:
        example = {"identifier": "LAV-0", "url": "https://linear.app/issue/LAV-0", "existing": False}
        log(f"--- Linear issue: {args.title} (Urgent)\n{body}")
        log(f"--- Linear comment while that issue is open\n{comment}")
        log(f"--- Slack\n{render_slack(args.title, failed, len(samples), run_url, example)}")
        return 0

    filed = None
    api_key = env.get("LINEAR_API_KEY", "")
    team_key = env.get("LINEAR_TEAM_KEY", "")
    if api_key and team_key:
        filed = file_issue(
            Linear(api_key, team_key, post=post),
            args.title,
            body,
            comment,
            marker_line,
            delegate=env.get("LINEAR_DELEGATE", ""),
            assignee_email=env.get("LINEAR_ASSIGNEE_EMAIL", ""),
            log=log,
        )
    else:
        log("::warning::LINEAR_API_KEY or LINEAR_TEAM_KEY is not set, no Linear issue was filed")

    posted = False
    webhook = env.get("SLACK_WEBHOOK_URL", "")
    if webhook:
        text = render_slack(args.title, failed, len(samples), run_url, filed)
        posted = post_slack(webhook, text, post=post, log=log)
    else:
        log("::warning::SLACK_WEBHOOK_URL is not set, nothing was posted to Slack")

    if not (filed or posted):
        log("::error::the failed nightly run was reported neither to Slack nor to Linear")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
