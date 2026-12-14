//! Go ⇄ Rust compatibility tests for `ghapi2db`.
//!
//! Every case runs each binary against its own scratch database
//! (`dbtest_ghapi2db_<case>_<go|rs>`, the full DevStats schema plus the
//! case's seed rows) and its own scripted fake GitHub API
//! (`devstats_compat::github::FakeGitHub`, reached through
//! `GHA2DB_GITHUB_API_URL`; GraphQL included), usually with all but one of
//! the tool's passes skipped. Compared per run: the exit code, stdout (as
//! lines, with the API URL, the binary path, durations, now-derived event
//! ids / time stamps / `recent` dates masked; in order for single-threaded
//! cases, as a sorted multiset otherwise), the `Error: '…'` stderr lines;
//! afterwards every table of the database(s) (rows with the now-derived ids
//! and time stamps masked) and the sorted log of the API requests each
//! binary made (method, path, query, token, `Accept`, GraphQL bodies).
//!
//! The fixtures use 2020 dates; `GHA2DB_RECENT_RANGE` /
//! `GHA2DB_RECENT_REPOS_RANGE` are set to `10 years` so they count as
//! recent (dates in 2010 are "older than the recent range").
//!
//! The tests need a PostgreSQL server (`test.sh` finds one; skipped
//! otherwise).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use devstats_compat::github::{FakeGitHub, Logged, Scripted};
use devstats_compat::pg::{self as cpg, TestDb, NARROW_COMMIT_IDS, WIDENED_COMMIT_IDS};
use devstats_compat::{fixture, go_binary, is_go_duration, run, rust_binary, Invocation, Outcome};
use regex::Regex;
use serde_json::{json, Value};
use tempfile::TempDir;

fn go_bin() -> Option<PathBuf> {
    go_binary("ghapi2db")
}

fn rust_bin() -> PathBuf {
    rust_binary(env!("CARGO_BIN_EXE_ghapi2db"))
}

/// `Invocation` borrows its environment; the handful of strings per case are
/// simply leaked for the life of the test process.
fn leak(s: &str) -> &'static str {
    Box::leak(s.to_string().into_boxed_str())
}

const REPO: &str = "org/repo";
const REPO_ID: i64 = 500;
const ORG_ID: i64 = 1;
const V3_ACCEPT: &str = "application/vnd.github.v3+json";
const SQUIRREL_ACCEPT: &str = "application/vnd.github.squirrel-girl-preview";
const REVIEW_COMMENTS_ACCEPT: &str =
    "application/vnd.github.squirrel-girl-preview, application/vnd.github.comfort-fade-preview+json";
const MERCY_ACCEPT: &str = "application/vnd.github.mercy-preview+json";
/// SHA-1 of `alice`, the login anonymised by the `hide.csv` cases.
const ALICE_SHA1: &str = "522b276a356bdf39013dfabea2cd43e141ecc9e8";
const OLD: &str = "2010-01-01T00:00:00Z";

/// `Time: 1.234s`, `waiting 5s (0)`, `wait 8s`, `reset in 5s` — Go
/// `time.Duration`s after a marker.
static DURATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(Time: |waiting |wait |message: |don't want to wait |reset in |difference for sha [0-9a-f]+: )(-?[0-9][0-9.hmsµn]*)",
    )
    .unwrap()
});
/// Durations inside `%+v` slices: `waitPeriod: [59m59.999s]`, `resets in: [...]`.
static DURATION_LIST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(waitPeriod: |reset: |resets in:? )\[([^\]]*)\]").unwrap());
/// go-github's `[rate reset in 59m59s]` / `[rate limit was reset 1s ago]`.
static RATE_RESET: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[rate (?:reset in|limit was reset) [^\]]*\]").unwrap());
/// `EventID: 56612345678901` inside an `IssueConfig` string (now-derived).
static EVENT_ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"EventID: \d+").unwrap());
/// A `time.Now()`-derived time stamp (the fixtures use 2020 dates).
static NOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"20(?:2[5-9]|[3-9]\d)-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?(?: [+-]\d{4} \S+(?: m=[+-][\d.]+)?)?")
        .unwrap()
});
/// The `recent` dates (`HourStart(now) - 10 years`, so 2016) after their
/// markers: `recent date: …`, `Repos to process from …:`, `] < …:`.
static RECENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(recent date: |Repos to process from |\] < |active since |\(no [A-Za-z ]+ since |updates since )\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)? [+-]\d{4} [A-Za-z0-9+-]+")
        .unwrap()
});
/// `since=2016-…Z` query parameters derived from the recent date.
static RECENT_SINCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"since=20[01]\d-\d\d-\d\dT\d\d%3A\d\d%3A\d\dZ").unwrap());
/// `lib.ProgressInfo` lines (only after 10 seconds — dropped).
static PROGRESS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\d+/\d+ \(\d+\.\d{3}%\), ETA: ").unwrap());
/// A timestamp cell of a dump (`2026-09-12 01:02:03.123456`).
static TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\d{4})-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?([+-]\d{2}(:\d{2})?)?$").unwrap()
});
/// A value of the `now()`-derived event id family (`2^48 + UnixNano/31622`).
static BIG_ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\d{13,}$").unwrap());

// ---------------------------------------------------------------------------
// GitHub JSON builders
// ---------------------------------------------------------------------------

fn user(id: i64, login: &str) -> Value {
    json!({
        "login": login,
        "id": id,
        "node_id": format!("MDQ6VXNlcj{id}"),
        "avatar_url": format!("https://avatars.githubusercontent.com/u/{id}?v=4"),
        "url": format!("https://api.github.com/users/{login}"),
        "html_url": format!("https://github.com/{login}"),
        "type": "User",
        "site_admin": false
    })
}

fn label(id: i64, name: &str) -> Value {
    json!({
        "id": id,
        "node_id": format!("MDU6TGFiZWw{id}"),
        "url": format!("https://api.github.com/repos/{REPO}/labels/{name}"),
        "name": name,
        "color": "d73a4a",
        "default": false,
        "description": format!("label {name}")
    })
}

fn milestone(id: i64, number: i64, title: &str) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/milestones/{number}"),
        "html_url": format!("https://github.com/{REPO}/milestone/{number}"),
        "id": id,
        "node_id": format!("MDk6TWlsZXN0b25l{id}"),
        "number": number,
        "title": title,
        "description": format!("milestone {title}"),
        "creator": user(11, "alice"),
        "open_issues": 2,
        "closed_issues": 1,
        "state": "open",
        "created_at": "2020-01-10T10:00:00Z",
        "updated_at": "2020-01-11T10:00:00Z",
        "due_on": "2020-06-30T07:00:00Z",
        "closed_at": null
    })
}

/// An issue (`pull_request` present when `pr`) of `repo`.
#[derive(Clone)]
struct IssueSpec {
    id: i64,
    number: i64,
    title: String,
    body: Option<String>,
    state: &'static str,
    user: (i64, &'static str),
    assignee: Option<(i64, &'static str)>,
    assignees: Vec<(i64, &'static str)>,
    labels: Vec<(i64, &'static str)>,
    milestone: Option<Value>,
    pr: bool,
    repo: String,
}

impl IssueSpec {
    fn new(id: i64, number: i64) -> IssueSpec {
        IssueSpec {
            id,
            number,
            title: format!("Issue {number}"),
            body: Some(format!("Body of issue {number}")),
            state: "open",
            user: (11, "alice"),
            assignee: None,
            assignees: Vec::new(),
            labels: Vec::new(),
            milestone: None,
            pr: false,
            repo: REPO.to_string(),
        }
    }
    fn pr(mut self) -> Self {
        self.pr = true;
        self.title = format!("PR {}", self.number);
        self
    }
    fn title(mut self, t: &str) -> Self {
        self.title = t.to_string();
        self
    }
    fn state(mut self, s: &'static str) -> Self {
        self.state = s;
        self
    }
    fn labels(mut self, l: Vec<(i64, &'static str)>) -> Self {
        self.labels = l;
        self
    }
    fn assignee(mut self, a: (i64, &'static str)) -> Self {
        self.assignee = Some(a);
        self.assignees = vec![a];
        self
    }
    fn milestone(mut self, m: Value) -> Self {
        self.milestone = Some(m);
        self
    }
    fn repo(mut self, r: &str) -> Self {
        self.repo = r.to_string();
        self
    }
    fn json(&self) -> Value {
        let mut v = json!({
            "url": format!("https://api.github.com/repos/{}/issues/{}", self.repo, self.number),
            "repository_url": format!("https://api.github.com/repos/{}", self.repo),
            "html_url": format!("https://github.com/{}/issues/{}", self.repo, self.number),
            "id": self.id,
            "node_id": format!("MDU6SXNzdWU{}", self.id),
            "number": self.number,
            "title": self.title,
            "user": user(self.user.0, self.user.1),
            "labels": self.labels.iter().map(|(id, n)| label(*id, n)).collect::<Vec<_>>(),
            "state": self.state,
            "locked": false,
            "assignee": self.assignee.map(|(id, l)| user(id, l)),
            "assignees": self.assignees.iter().map(|(id, l)| user(*id, l)).collect::<Vec<_>>(),
            "milestone": self.milestone,
            "comments": 0,
            "created_at": "2020-03-01T12:00:00Z",
            "updated_at": "2020-03-02T13:30:00Z",
            "closed_at": if self.state == "closed" { json!("2020-03-03T14:00:00Z") } else { Value::Null },
            "author_association": "CONTRIBUTOR",
            "body": self.body,
        });
        if self.pr {
            v["pull_request"] = json!({
                "url": format!("https://api.github.com/repos/{}/pulls/{}", self.repo, self.number),
                "html_url": format!("https://github.com/{}/pull/{}", self.repo, self.number),
                "diff_url": format!("https://github.com/{}/pull/{}.diff", self.repo, self.number),
                "patch_url": format!("https://github.com/{}/pull/{}.patch", self.repo, self.number),
                "merged_at": null
            });
        }
        v
    }
}

/// A `GET /repos/{owner}/{repo}/pulls/{number}` body for `issue` (a PR).
fn pr_json(issue: &IssueSpec) -> Value {
    let branch = |label: &str, r: &str, sha: &str| {
        json!({
            "label": format!("org:{label}"),
            "ref": r,
            "sha": sha,
            "user": user(1, "org"),
            "repo": {"id": REPO_ID, "name": "repo", "full_name": issue.repo, "owner": user(1, "org")}
        })
    };
    json!({
        "url": format!("https://api.github.com/repos/{}/pulls/{}", issue.repo, issue.number),
        "id": issue.id + 100,
        "node_id": format!("MDExOlB1bGxSZXF1ZXN0{}", issue.id),
        "html_url": format!("https://github.com/{}/pull/{}", issue.repo, issue.number),
        "number": issue.number,
        "state": issue.state,
        "locked": false,
        "title": issue.title,
        "user": user(issue.user.0, issue.user.1),
        "body": issue.body,
        "created_at": "2020-04-01T08:00:00Z",
        "updated_at": "2020-04-02T09:00:00Z",
        "closed_at": if issue.state == "closed" { json!("2020-04-03T10:00:00Z") } else { Value::Null },
        "merged_at": null,
        "merge_commit_sha": "1111111111111111111111111111111111111111",
        "assignee": issue.assignee.map(|(id, l)| user(id, l)),
        "assignees": issue.assignees.iter().map(|(id, l)| user(*id, l)).collect::<Vec<_>>(),
        "requested_reviewers": [],
        "requested_teams": [],
        "labels": issue.labels.iter().map(|(id, n)| label(*id, n)).collect::<Vec<_>>(),
        "milestone": issue.milestone,
        "draft": false,
        "head": branch("feature", "feature", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
        "base": branch("main", "main", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        "author_association": "MEMBER",
        "merged": false,
        "mergeable": true,
        "rebaseable": true,
        "mergeable_state": "clean",
        "merged_by": null,
        "comments": 1,
        "review_comments": 2,
        "maintainer_can_modify": true,
        "commits": 3,
        "additions": 40,
        "deletions": 5,
        "changed_files": 2
    })
}

/// A repository issue event (`GET /repos/{owner}/{repo}/issues/events`).
fn issue_event(
    id: i64,
    event: Option<&str>,
    actor: (i64, &str),
    created_at: &str,
    issue: Option<&IssueSpec>,
) -> Value {
    let mut v = json!({
        "id": id,
        "node_id": format!("MDEwOklzc3VlRXZlbnQ{id}"),
        "url": format!("https://api.github.com/repos/{REPO}/issues/events/{id}"),
        "actor": user(actor.0, actor.1),
        "event": event,
        "commit_id": null,
        "commit_url": null,
        "created_at": created_at,
        "issue": issue.map(|i| i.json())
    });
    if event == Some("renamed") {
        v["rename"] = json!({"from": "Old title", "to": "Renamed title"});
    }
    if event == Some("labeled") {
        v["label"] = json!({"name": "bug", "color": "d73a4a"});
    }
    v
}

/// A repository commit (`GET /repos/{owner}/{repo}/commits`).
#[derive(Clone)]
struct CommitSpec {
    sha: String,
    author: Option<(i64, &'static str)>,
    committer: Option<(i64, &'static str)>,
    author_name: &'static str,
    author_email: &'static str,
    committer_name: &'static str,
    committer_email: &'static str,
    date: &'static str,
    message: &'static str,
}

impl CommitSpec {
    fn new(sha: &str) -> CommitSpec {
        CommitSpec {
            sha: sha.to_string(),
            author: Some((11, "alice")),
            committer: Some((11, "alice")),
            author_name: "Alice A",
            author_email: "alice@example.com",
            committer_name: "Alice A",
            committer_email: "alice@example.com",
            date: "2020-03-01T10:00:00Z",
            message: "Fix the thing",
        }
    }
    fn author(
        mut self,
        a: Option<(i64, &'static str)>,
        name: &'static str,
        email: &'static str,
    ) -> Self {
        self.author = a;
        self.author_name = name;
        self.author_email = email;
        self
    }
    fn committer(
        mut self,
        c: Option<(i64, &'static str)>,
        name: &'static str,
        email: &'static str,
    ) -> Self {
        self.committer = c;
        self.committer_name = name;
        self.committer_email = email;
        self
    }
    fn date(mut self, d: &'static str) -> Self {
        self.date = d;
        self
    }
    fn json(&self) -> Value {
        json!({
            "sha": self.sha,
            "node_id": format!("MDY6Q29tbWl0{}", self.sha),
            "commit": {
                "author": {"name": self.author_name, "email": self.author_email, "date": self.date},
                "committer": {"name": self.committer_name, "email": self.committer_email, "date": self.date},
                "message": self.message,
                "tree": {"sha": "cccccccccccccccccccccccccccccccccccccccc", "url": ""},
                "url": format!("https://api.github.com/repos/{REPO}/git/commits/{}", self.sha),
                "comment_count": 0,
                "verification": {"verified": false, "reason": "unsigned", "signature": null, "payload": null}
            },
            "url": format!("https://api.github.com/repos/{REPO}/commits/{}", self.sha),
            "html_url": format!("https://github.com/{REPO}/commit/{}", self.sha),
            "comments_url": format!("https://api.github.com/repos/{REPO}/commits/{}/comments", self.sha),
            "author": self.author.map(|(id, l)| user(id, l)),
            "committer": self.committer.map(|(id, l)| user(id, l)),
            "parents": [{"sha": "dddddddddddddddddddddddddddddddddddddddd", "url": "", "html_url": ""}]
        })
    }
}

fn license_json(key: &str, name: &str) -> Value {
    json!({
        "name": "LICENSE",
        "path": "LICENSE",
        "sha": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
        "size": 1071,
        "url": format!("https://api.github.com/repos/{REPO}/contents/LICENSE?ref=main"),
        "html_url": format!("https://github.com/{REPO}/blob/main/LICENSE"),
        "git_url": format!("https://api.github.com/repos/{REPO}/git/blobs/eeee"),
        "download_url": format!("https://raw.githubusercontent.com/{REPO}/main/LICENSE"),
        "type": "file",
        "content": "TUlUIExpY2Vuc2U=\n",
        "encoding": "base64",
        "_links": {"self": "", "git": "", "html": ""},
        "license": {
            "key": key,
            "name": name,
            "spdx_id": key.to_uppercase(),
            "url": format!("https://api.github.com/licenses/{key}"),
            "node_id": "MDc6TGljZW5zZTEz"
        }
    })
}

fn issue_comment_json(
    id: i64,
    issue_number: i64,
    user_: (i64, &str),
    created_at: &str,
    updated_at: Option<&str>,
    body: &str,
) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/issues/comments/{id}"),
        "html_url": format!("https://github.com/{REPO}/issues/{issue_number}#issuecomment-{id}"),
        "issue_url": format!("https://api.github.com/repos/{REPO}/issues/{issue_number}"),
        "id": id,
        "node_id": format!("MDEyOklzc3VlQ29tbWVudD{id}"),
        "user": user(user_.0, user_.1),
        "created_at": created_at,
        "updated_at": updated_at,
        "author_association": "CONTRIBUTOR",
        "body": body,
        "reactions": {"url": "", "total_count": 0}
    })
}

fn review_comment_json(
    id: i64,
    pr_number: i64,
    user_: (i64, &str),
    created_at: &str,
    body: &str,
    review_id: Option<i64>,
) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/pulls/comments/{id}"),
        "pull_request_review_id": review_id,
        "id": id,
        "node_id": format!("MDI0OlB1bGxSZXF1ZXN0UmV2aWV3Q29tbWVudD{id}"),
        "diff_hunk": "@@ -1,3 +1,4 @@",
        "path": "src/main.go",
        "position": 4,
        "original_position": 4,
        "commit_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "original_commit_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "user": user(user_.0, user_.1),
        "body": body,
        "created_at": created_at,
        "updated_at": created_at,
        "html_url": format!("https://github.com/{REPO}/pull/{pr_number}#discussion_r{id}"),
        "pull_request_url": format!("https://api.github.com/repos/{REPO}/pulls/{pr_number}"),
        "author_association": "MEMBER",
        "line": 5,
        "original_line": 5,
        "side": "RIGHT"
    })
}

fn commit_comment_json(id: i64, user_: (i64, &str), created_at: &str, body: &str) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/comments/{id}"),
        "html_url": format!("https://github.com/{REPO}/commit/aaaa#commitcomment-{id}"),
        "id": id,
        "node_id": format!("MDEzOkNvbW1pdENvbW1lbnQ{id}"),
        "user": user(user_.0, user_.1),
        "position": 7,
        "line": 7,
        "path": "README.md",
        "commit_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "created_at": created_at,
        "updated_at": created_at,
        "author_association": "MEMBER",
        "body": body
    })
}

fn review_json(
    id: i64,
    user_: (i64, &str),
    submitted_at: &str,
    state: &str,
    body: Option<&str>,
) -> Value {
    json!({
        "id": id,
        "node_id": format!("MDE3OlB1bGxSZXF1ZXN0UmV2aWV3{id}"),
        "user": user(user_.0, user_.1),
        "body": body,
        "state": state,
        "html_url": format!("https://github.com/{REPO}/pull/2#pullrequestreview-{id}"),
        "pull_request_url": format!("https://api.github.com/repos/{REPO}/pulls/2"),
        "author_association": "COLLABORATOR",
        "submitted_at": submitted_at,
        "commit_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    })
}

/// A pull request list entry (`GET /repos/{owner}/{repo}/pulls`).
fn pr_list_json(number: i64, updated_at: &str) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/pulls/{number}"),
        "id": 200 + number,
        "number": number,
        "state": "open",
        "title": format!("PR {number}"),
        "user": user(12, "bob"),
        "created_at": "2020-04-01T08:00:00Z",
        "updated_at": updated_at,
        "head": {"sha": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "ref": "feature"},
        "base": {"sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ref": "main"}
    })
}

fn fork_json(id: i64, owner: (i64, &str), created_at: &str, stars: i64) -> Value {
    json!({
        "id": id,
        "node_id": format!("MDEwOlJlcG9zaXRvcnk{id}"),
        "name": "repo",
        "full_name": format!("{}/repo", owner.1),
        "private": false,
        "owner": user(owner.0, owner.1),
        "html_url": format!("https://github.com/{}/repo", owner.1),
        "description": "A fork",
        "fork": true,
        "created_at": created_at,
        "updated_at": "2020-05-02T10:00:00Z",
        "pushed_at": "2020-05-02T11:00:00Z",
        "homepage": null,
        "size": 100,
        "stargazers_count": stars,
        "watchers_count": stars,
        "language": "Go",
        "forks_count": 2,
        "open_issues_count": 1,
        "default_branch": "main",
        "topics": []
    })
}

fn asset_json(id: i64, name: &str, uploader: Option<(i64, &str)>) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/releases/assets/{id}"),
        "id": id,
        "node_id": format!("MDEyOlJlbGVhc2VBc3NldD{id}"),
        "name": name,
        "label": "",
        "uploader": uploader.map(|(id, l)| user(id, l)),
        "content_type": "application/gzip",
        "state": "uploaded",
        "size": 12345,
        "download_count": 7,
        "created_at": "2020-06-01T10:05:00Z",
        "updated_at": "2020-06-01T10:06:00Z",
        "browser_download_url": format!("https://github.com/{REPO}/releases/download/v1/{name}")
    })
}

fn release_json(
    id: i64,
    tag: &str,
    created_at: &str,
    published_at: Option<&str>,
    assets: Vec<Value>,
) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/releases/{id}"),
        "html_url": format!("https://github.com/{REPO}/releases/tag/{tag}"),
        "id": id,
        "node_id": format!("MDc6UmVsZWFzZT{id}"),
        "tag_name": tag,
        "target_commitish": "main",
        "name": format!("Release {tag}"),
        "draft": false,
        "author": user(12, "bob"),
        "prerelease": tag.contains("rc"),
        "created_at": created_at,
        "published_at": published_at,
        "assets": assets,
        "tarball_url": format!("https://api.github.com/repos/{REPO}/tarball/{tag}"),
        "zipball_url": format!("https://api.github.com/repos/{REPO}/zipball/{tag}"),
        "body": format!("Notes for {tag}")
    })
}

/// A GraphQL stargazers page: `edges` = (starredAt, login, databaseId).
fn gql_page(edges: &[(&str, &str, i64)], has_prev: bool, start_cursor: &str) -> Value {
    gql_page_count(edges, has_prev, start_cursor, edges.len() as i64)
}

/// A stargazers GraphQL page whose repository reports `star_count` stars
/// (GitHub keeps serving `stargazerCount` for repos whose stargazer list it
/// hides since 2026-06-30).
fn gql_page_count(
    edges: &[(&str, &str, i64)],
    has_prev: bool,
    start_cursor: &str,
    star_count: i64,
) -> Value {
    json!({
        "data": {
            "repository": {
                "stargazerCount": star_count,
                "stargazers": {
                    "pageInfo": {"hasPreviousPage": has_prev, "startCursor": start_cursor},
                    "edges": edges.iter().map(|(at, login, id)| json!({
                        "starredAt": at,
                        "node": {"login": login, "databaseId": id}
                    })).collect::<Vec<_>>()
                }
            }
        }
    })
}

/// `GET /rate_limit` body with the given core state.
fn rate_json(limit: i64, remaining: i64, reset_in: i64) -> Value {
    let reset = devstats_compat::github::now_unix() + reset_in;
    let core =
        json!({"limit": limit, "used": limit - remaining, "remaining": remaining, "reset": reset});
    json!({
        "resources": {
            "core": core,
            "search": {"limit": 30, "used": 0, "remaining": 30, "reset": reset},
            "graphql": {"limit": 5000, "used": 0, "remaining": 5000, "reset": reset}
        },
        "rate": core
    })
}

fn events_path(repo: &str) -> String {
    format!("/repos/{repo}/issues/events")
}

fn pr_path(repo: &str, number: i64) -> String {
    format!("/repos/{repo}/pulls/{number}")
}

// ---------------------------------------------------------------------------
// Database seeds
// ---------------------------------------------------------------------------

fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn sql_ts(s: &str) -> String {
    sql_str(&s.replace('T', " ").replace('Z', ""))
}

/// A GHA event of `repo` (makes it a recent repository).
fn seed_event(
    id: i64,
    e_type: &str,
    repo: &str,
    repo_id: i64,
    actor: (i64, &str),
    created_at: &str,
) -> String {
    format!(
        "insert into gha_events(id, type, actor_id, repo_id, created_at, org_id, dup_actor_login, dup_repo_name) \
         values({id}, {}, {}, {repo_id}, {}, {ORG_ID}, {}, {});",
        sql_str(e_type),
        actor.0,
        sql_ts(created_at),
        sql_str(actor.1),
        sql_str(repo)
    )
}

fn seed_repo(id: i64, name: &str, license_key: Option<&str>) -> String {
    format!(
        "insert into gha_repos(id, name, org_id, org_login, license_key, license_name, license_prob, created_at, updated_at) \
         values({id}, {}, {ORG_ID}, 'org', {}, {}, {}, '2020-01-01 00:00:00', '2020-01-01 00:00:00');",
        sql_str(name),
        license_key.map(sql_str).unwrap_or_else(|| "null".to_string()),
        license_key
            .map(|k| sql_str(&format!("{k} license")))
            .unwrap_or_else(|| "null".to_string()),
        if license_key.is_some() { "100" } else { "null" }
    )
}

fn seed_actor(id: i64, login: &str, name: &str) -> String {
    format!(
        "insert into gha_actors(id, login, name) values({id}, {}, {});",
        sql_str(login),
        sql_str(name)
    )
}

fn seed_commit(
    sha: &str,
    event_id: i64,
    author_name: &str,
    author_email: &str,
    created_at: &str,
) -> String {
    format!(
        "insert into gha_commits(sha, event_id, author_name, message, is_distinct, dup_actor_id, dup_actor_login, \
         dup_repo_id, dup_repo_name, dup_type, dup_created_at, author_email) values({}, {event_id}, {}, 'msg', true, 11, \
         'alice', {REPO_ID}, {}, 'PushEvent', {}, {});",
        sql_str(sha),
        sql_str(author_name),
        sql_str(REPO),
        sql_ts(created_at),
        sql_str(author_email)
    )
}

fn seed_issue_row(id: i64, event_id: i64, number: i64, pr: bool) -> String {
    format!(
        "insert into gha_issues(id, event_id, body, comments, created_at, locked, number, state, title, updated_at, \
         user_id, is_pull_request, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at, \
         dup_user_login) values({id}, {event_id}, 'b', 0, '2020-03-01 12:00:00', false, {number}, 'open', 'Issue {number}', \
         '2020-03-01 12:00:00', 11, {pr}, 11, 'alice', {REPO_ID}, {}, 'IssuesEvent', '2020-03-01 12:00:00', 'alice');",
        sql_str(REPO)
    )
}

fn seed_pr_row(id: i64, event_id: i64, number: i64) -> String {
    format!(
        "insert into gha_pull_requests(id, event_id, user_id, base_sha, head_sha, number, state, title, created_at, \
         updated_at, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at, dup_user_login) \
         values({id}, {event_id}, 12, 'aaaa', 'bbbb', {number}, 'open', 'PR {number}', '2020-04-01 08:00:00', \
         '2020-04-02 09:00:00', 12, 'bob', {REPO_ID}, {}, 'PullRequestEvent', '2020-04-01 08:00:00', 'bob');",
        sql_str(REPO)
    )
}

fn base_seed() -> String {
    let mut s = seed_event(
        1000,
        "IssuesEvent",
        REPO,
        REPO_ID,
        (11, "alice"),
        "2020-02-01T10:00:00Z",
    );
    s.push_str(&seed_repo(REPO_ID, REPO, None));
    s.push_str(&seed_actor(11, "alice", "Alice A"));
    s.push_str(&seed_actor(12, "bob", "Bob B"));
    s
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

/// The pass of the tool a case exercises (the others are skipped through
/// the `GHA2DB_GHAPISKIP*` variables).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Pass {
    None,
    Licenses,
    Langs,
    Events,
    Commits,
    Comments,
    Reviews,
    Forks,
    Releases,
    Stars,
    RepoStats,
    RepoEvents,
    IssuesPrs,
    All,
}

const SKIP_VARS: &[(Pass, &str)] = &[
    (Pass::Licenses, "GHA2DB_GHAPISKIPLICENSES"),
    (Pass::Langs, "GHA2DB_GHAPISKIPLANGS"),
    (Pass::Events, "GHA2DB_GHAPISKIPEVENTS"),
    (Pass::Commits, "GHA2DB_GHAPISKIPCOMMITS"),
    (Pass::Comments, "GHA2DB_GHAPISKIPCOMMENTS"),
    (Pass::Reviews, "GHA2DB_GHAPISKIPREVIEWS"),
    (Pass::Forks, "GHA2DB_GHAPISKIPFORKS"),
    (Pass::Releases, "GHA2DB_GHAPISKIPRELEASES"),
    (Pass::Stars, "GHA2DB_GHAPISKIPSTARS"),
    (Pass::RepoStats, "GHA2DB_GHAPISKIPREPOSTATS"),
    (Pass::RepoEvents, "GHA2DB_GHAPISKIPREPOEVENTS"),
    (Pass::IssuesPrs, "GHA2DB_GHAPISKIPISSUESPRS"),
];

type Setup = Box<dyn Fn(&FakeGitHub) + Send + Sync>;

struct Case {
    name: &'static str,
    pass: Pass,
    /// Extra environment (on top of the database, API URL and OAuth ones).
    env: Vec<(String, String)>,
    /// `GHA2DB_GITHUB_OAUTH` (`None`: not set → `/etc/github/oauths` lookup
    /// → anonymous); `@file` writes the token(s) to a file and passes its path.
    oauth: Option<String>,
    /// SQL run on the fresh database before the first run.
    seed: String,
    setup: Setup,
    /// Consecutive runs of the binary against the same database and API.
    runs: usize,
    /// `hide/hide.csv` content in the working directory.
    hide: Option<String>,
    /// Point the binary at a closed port instead of the fake API.
    dead_api: bool,
    /// Compare stdout lines in order (single-threaded runs) or as a sorted
    /// multiset.
    ordered: bool,
    /// Lines starting with one of these prefixes are compared by prefix
    /// only (documented wording deviations).
    loose: Vec<String>,
    /// Compare the final database contents (off for multi-threaded runs of
    /// the events pass: artificial event ids are `UnixNano / 31622` and
    /// collide at random between workers).
    compare_data: bool,
    /// Copy the targeted postprocess SQL scripts into `util_sql/` of the
    /// working directory (with `GHA2DB_LOCAL=1`).
    util_sql: bool,
    /// Create a second database and pass it as `GHA2DB_AFFILIATIONS_DB`.
    affs_db: bool,
    /// `projects.yaml` content written to the working directory (with
    /// `GHA2DB_LOCAL=1`); `{db}` is replaced by the side's database name.
    projects_yaml: Option<String>,
}

impl Case {
    fn new(name: &'static str, pass: Pass) -> Case {
        let mut env = vec![
            ("GHA2DB_ST".to_string(), "1".to_string()),
            ("GHA2DB_RECENT_RANGE".to_string(), "10 years".to_string()),
            (
                "GHA2DB_RECENT_REPOS_RANGE".to_string(),
                "10 years".to_string(),
            ),
            ("GHA2DB_MAX_GHAPI_RETRY".to_string(), "2".to_string()),
            // poll `/rate_limit` before every API call (no caching), so the
            // request counts asserted below are deterministic; the cache has
            // its own `rate_limits_cache_*` tests
            (
                "GHA2DB_GHAPI_RATE_LIMITS_CACHE".to_string(),
                "0".to_string(),
            ),
            // legacy repository scope (repos with recent events, no GraphQL
            // heartbeat) - the default all-tracked-repos scope has its own
            // `scope_*` tests (`all_repos()`)
            (
                "GHA2DB_GHAPI_RECENT_REPOS_ONLY".to_string(),
                "1".to_string(),
            ),
        ];
        if pass == Pass::None {
            env.push(("GHA2DB_GHAPISKIP".to_string(), "1".to_string()));
        }
        for (p, var) in SKIP_VARS {
            if *p != pass && pass != Pass::All {
                env.push((var.to_string(), "1".to_string()));
            }
        }
        Case {
            name,
            pass,
            env,
            oauth: Some("tok1".to_string()),
            seed: base_seed(),
            setup: Box::new(|_| {}),
            runs: 1,
            hide: None,
            dead_api: false,
            ordered: true,
            loose: Vec::new(),
            compare_data: true,
            util_sql: false,
            affs_db: false,
            projects_yaml: None,
        }
    }
    fn loose(mut self, prefix: &str) -> Self {
        self.loose.push(prefix.to_string());
        self
    }
    fn env(mut self, k: &str, v: &str) -> Self {
        self.env.retain(|(ek, _)| ek != k);
        self.env.push((k.to_string(), v.to_string()));
        self
    }
    /// Single-threaded, but Go's per-repo output order is random (map
    /// iteration): stdout compared as a multiset.
    fn unordered(mut self) -> Self {
        self.ordered = false;
        self
    }
    /// Multi-threaded (drop `GHA2DB_ST`): stdout compared as a multiset.
    fn mt(mut self) -> Self {
        self.env.retain(|(k, _)| k != "GHA2DB_ST");
        self.ordered = false;
        self
    }
    fn no_data_compare(mut self) -> Self {
        self.compare_data = false;
        self
    }
    /// The default scope: every `gha_repos` repository gated by the GraphQL
    /// heartbeat (drop the legacy `GHA2DB_GHAPI_RECENT_REPOS_ONLY`).
    fn all_repos(mut self) -> Self {
        self.env
            .retain(|(k, _)| k != "GHA2DB_GHAPI_RECENT_REPOS_ONLY");
        self
    }
    fn oauth(mut self, o: Option<&str>) -> Self {
        self.oauth = o.map(str::to_string);
        self
    }
    /// Replace the default seed.
    fn seed_only(mut self, seed: &str) -> Self {
        self.seed = seed.to_string();
        self
    }
    fn seed(mut self, extra: &str) -> Self {
        self.seed.push_str(extra);
        self
    }
    fn setup(mut self, f: impl Fn(&FakeGitHub) + Send + Sync + 'static) -> Self {
        self.setup = Box::new(f);
        self
    }
    fn runs(mut self, n: usize) -> Self {
        self.runs = n;
        self
    }
    fn hide(mut self, csv: &str) -> Self {
        self.hide = Some(csv.to_string());
        self
    }
    fn dead_api(mut self) -> Self {
        self.dead_api = true;
        self
    }
    fn util_sql(mut self) -> Self {
        self.util_sql = true;
        self.env.push(("GHA2DB_LOCAL".to_string(), "1".to_string()));
        self
    }
    fn affs_db(mut self) -> Self {
        self.affs_db = true;
        self
    }
    fn projects_yaml(mut self, yaml: &str) -> Self {
        self.projects_yaml = Some(yaml.to_string());
        if !self.env.iter().any(|(k, _)| k == "GHA2DB_LOCAL") {
            self.env.push(("GHA2DB_LOCAL".to_string(), "1".to_string()));
        }
        self
    }
}

type TableDump = (Vec<String>, Vec<Vec<String>>);

/// One binary's runs of a case.
struct Side {
    db: TestDb,
    affs: Option<TestDb>,
    api: FakeGitHub,
    dir: TempDir,
    outs: Vec<Outcome>,
    bin_str: String,
}

fn mask_cell(v: &str) -> String {
    if BIG_ID.is_match(v) {
        return "<evid>".to_string();
    }
    if let Some(c) = TIMESTAMP.captures(v) {
        if c[1].parse::<i32>().unwrap() >= 2025 {
            return "<now>".to_string();
        }
    }
    v.to_string()
}

fn dump_db(db: &TestDb) -> BTreeMap<String, TableDump> {
    let con = db.conn();
    let mut res = BTreeMap::new();
    for t in cpg::tables(&con) {
        let mut cols = cpg::table_columns(&con, &t);
        cols.sort();
        let names: Vec<String> = cols.iter().map(|c| format!("\"{}\"::text", c.0)).collect();
        let order: Vec<String> = (1..=names.len()).map(|i| i.to_string()).collect();
        let mut rows: Vec<Vec<String>> = cpg::snapshot(
            &con,
            &format!(
                "select {} from \"{t}\" order by {}",
                names.join(", "),
                order.join(", ")
            ),
            &[],
        )
        .rows
        .into_iter()
        .map(|r| r.into_iter().map(|v| mask_cell(&v)).collect())
        .collect();
        rows.sort();
        if !rows.is_empty() {
            res.insert(t, (cols.iter().map(|c| c.0.clone()).collect(), rows));
        }
    }
    con.close();
    res
}

impl Side {
    fn mask(&self, l: &str) -> String {
        let l = l.replace(self.api.base_url(), "<api>/");
        let l = l.replace(&self.bin_str, "<bin>");
        let l = l.replace(&self.db.name, "<db>");
        let l = match &self.affs {
            Some(a) => l.replace(&a.name, "<affsdb>"),
            None => l,
        };
        let l = DURATION.replace_all(&l, |c: &regex::Captures| {
            if is_go_duration(&c[2]) {
                format!("{}<dur>", &c[1])
            } else {
                c[0].to_string()
            }
        });
        let l = DURATION_LIST.replace_all(&l, |c: &regex::Captures| {
            let items: Vec<String> = c[2]
                .split(' ')
                .map(|d| {
                    if is_go_duration(d) {
                        "<dur>".to_string()
                    } else {
                        d.to_string()
                    }
                })
                .collect();
            format!("{}[{}]", &c[1], items.join(" "))
        });
        let l = RATE_RESET.replace_all(&l, "[rate reset in <dur>]");
        let l = EVENT_ID.replace_all(&l, "EventID: <evid>");
        let l = RECENT.replace_all(&l, "${1}<recent>");
        NOW.replace_all(&l, "<now>").into_owned()
    }
    /// All stdout lines of run `i`, masked. Progress lines and the
    /// `Warning: Duplicate event N(2): […]` lines (two workers computing
    /// `UnixNano / 31622` in the same 31.6 µs window — timing dependent) are
    /// dropped.
    fn lines(&self, i: usize) -> Vec<String> {
        self.outs[i]
            .stdout_str()
            .lines()
            .filter(|l| !PROGRESS.is_match(l) && !l.starts_with("Warning: Duplicate event "))
            .map(|l| self.mask(l))
            .collect()
    }
    fn sorted_lines(&self, i: usize) -> Vec<String> {
        let mut v = self.lines(i);
        v.sort();
        v
    }
    /// The `Error: '…'` stderr lines of run `i`, masked.
    fn errors(&self, i: usize) -> Vec<String> {
        self.outs[i]
            .stderr_str()
            .lines()
            .filter(|l| l.starts_with("Error: '"))
            .map(|l| self.mask(l))
            .collect()
    }
    fn code(&self, i: usize) -> Option<i32> {
        self.outs[i].code
    }
    fn expect_line(&self, i: usize, line: &str) {
        let lines = self.lines(i);
        assert!(
            lines.iter().any(|l| l == line),
            "missing {line:?} in run #{i}: {lines:#?}"
        );
    }
    fn expect_no_line(&self, i: usize, line: &str) {
        let lines = self.lines(i);
        assert!(
            !lines.iter().any(|l| l == line),
            "unexpected {line:?} in run #{i}: {lines:#?}"
        );
    }
    fn expect_prefix(&self, i: usize, prefix: &str) {
        let lines = self.lines(i);
        assert!(
            lines.iter().any(|l| l.starts_with(prefix)),
            "no line starting with {prefix:?} in run #{i}: {lines:#?}"
        );
    }
    fn expect_no_prefix(&self, i: usize, prefix: &str) {
        let lines = self.lines(i);
        assert!(
            !lines.iter().any(|l| l.starts_with(prefix)),
            "unexpected line starting with {prefix:?} in run #{i}: {lines:#?}"
        );
    }
    fn count_prefix(&self, i: usize, prefix: &str) -> usize {
        self.lines(i)
            .iter()
            .filter(|l| l.starts_with(prefix))
            .count()
    }
    fn query(&self, sql: &str) -> Vec<Vec<String>> {
        let con = self.db.conn();
        let snap = cpg::snapshot(&con, sql, &[]);
        con.close();
        snap.rows
    }
    fn count(&self, sql: &str) -> i64 {
        self.query(sql)[0][0].parse().unwrap()
    }
    fn column(&self, sql: &str) -> Vec<String> {
        self.query(sql).into_iter().map(|r| r[0].clone()).collect()
    }
    fn affs_query(&self, sql: &str) -> Vec<Vec<String>> {
        let con = self.affs.as_ref().expect("affs db").conn();
        let snap = cpg::snapshot(&con, sql, &[]);
        con.close();
        snap.rows
    }
    /// Every non-empty table of the main (and the affiliations) database.
    fn data(&self) -> BTreeMap<String, TableDump> {
        let mut d = dump_db(&self.db);
        if let Some(a) = &self.affs {
            for (t, v) in dump_db(a) {
                d.insert(format!("affs.{t}"), v);
            }
        }
        d
    }
    /// The API requests, as sorted summaries (GraphQL bodies appended).
    fn requests(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .api
            .requests()
            .iter()
            .map(|r: &Logged| {
                let mut s = RECENT_SINCE
                    .replace_all(&r.summary(), "since=<recent>")
                    .into_owned();
                if r.method == "POST" {
                    s.push_str(" body=");
                    s.push_str(&String::from_utf8_lossy(&r.body));
                }
                s
            })
            .collect();
        v.sort();
        v
    }
    /// The GraphQL request bodies in arrival order.
    fn graphql_bodies(&self) -> Vec<String> {
        self.api
            .requests()
            .iter()
            .filter(|r| r.path == "/graphql")
            .map(|r| String::from_utf8_lossy(&r.body).into_owned())
            .collect()
    }
}

fn run_side(bin: &Path, case: &Case, suffix: &str) -> Option<Side> {
    let schema = fs::read_to_string(fixture("structure/full_structure.sql")).unwrap();
    let db = TestDb::fresh(&format!("ghapi2db_{}_{}", case.name, suffix))?;
    db.exec(&schema);
    if !case.seed.is_empty() {
        db.exec(&case.seed);
    }
    let affs = if case.affs_db {
        let a = TestDb::fresh(&format!("ghapi2db_{}_{}_affs", case.name, suffix))?;
        a.exec(&schema);
        Some(a)
    } else {
        None
    };
    let api = FakeGitHub::start();
    (case.setup)(&api);
    let dir = tempfile::Builder::new()
        .prefix(&format!("g2r_ghapi2db_{}_{}_", case.name, suffix))
        .tempdir()
        .unwrap();
    if let Some(csv) = &case.hide {
        fs::create_dir_all(dir.path().join("hide")).unwrap();
        fs::write(dir.path().join("hide").join("hide.csv"), csv).unwrap();
    }
    if let Some(yaml) = &case.projects_yaml {
        fs::write(
            dir.path().join("projects.yaml"),
            yaml.replace("{db}", &db.name),
        )
        .unwrap();
    }
    if case.util_sql {
        fs::create_dir_all(dir.path().join("util_sql")).unwrap();
        for f in [
            "postprocess_texts_ids.sql",
            "postprocess_labels_ids.sql",
            "postprocess_issues_prs_ids.sql",
        ] {
            fs::copy(
                fixture(&format!("ghapi2db/util_sql/{f}")),
                dir.path().join("util_sql").join(f),
            )
            .unwrap();
        }
    }
    let api_url = if case.dead_api {
        "http://127.0.0.1:1/".to_string()
    } else {
        api.base_url().to_string()
    };
    let mut env: Vec<(&str, &str)> = db.env();
    env.push(("GHA2DB_GITHUB_API_URL", leak(&api_url)));
    env.push(("GHA2DB_PROJECT", "test"));
    if let Some(a) = &affs {
        env.push(("GHA2DB_AFFILIATIONS_DB", leak(&a.name)));
    }
    if let Some(o) = &case.oauth {
        if let Some(tokens) = o.strip_prefix('@') {
            let p = dir.path().join("oauth.txt");
            fs::write(&p, format!("{tokens}\n")).unwrap();
            env.push(("GHA2DB_GITHUB_OAUTH", leak(p.to_str().unwrap())));
        } else {
            env.push(("GHA2DB_GITHUB_OAUTH", leak(o)));
        }
    }
    for (k, v) in &case.env {
        env.push((leak(k), leak(v)));
    }
    let mut inv = Invocation::new().cwd(dir.path());
    for (k, v) in &env {
        inv = inv.env(k, v);
    }
    let mut outs = Vec::new();
    for _ in 0..case.runs {
        outs.push(run(bin, &inv));
    }
    Some(Side {
        db,
        affs,
        api,
        dir,
        outs,
        bin_str: bin.to_str().unwrap().to_string(),
    })
}

/// Run the case with both binaries and assert that they agree; returns the
/// two sides (Go first) for case-specific assertions, `None` when the DB
/// tests are skipped.
fn check(case: Case) -> Option<(Side, Side)> {
    let rs = run_side(&rust_bin(), &case, "rs")?;
    let _ = &rs.dir;
    let Some(go_bin) = go_bin() else {
        // Without the Go reference at least make sure the runs finished.
        return None;
    };
    let go = run_side(&go_bin, &case, "go").unwrap();
    for i in 0..case.runs {
        let ctx = || {
            format!(
                "\ncase {} ({:?}) run #{i}\n--- go (code {:?}) stdout ---\n{}\n--- go stderr ---\n{}\n--- rust (code {:?}) stdout ---\n{}\n--- rust stderr ---\n{}\n",
                case.name,
                case.pass,
                go.code(i),
                go.outs[i].stdout_str(),
                go.outs[i].stderr_str(),
                rs.code(i),
                rs.outs[i].stdout_str(),
                rs.outs[i].stderr_str()
            )
        };
        if std::env::var_os("G2R_DUMP").is_some() {
            eprintln!("{}", ctx());
        }
        assert_eq!(go.code(i), rs.code(i), "exit code differs{}", ctx());
        let loosen = |lines: Vec<String>| -> Vec<String> {
            lines
                .into_iter()
                .map(
                    |l| match case.loose.iter().find(|p| l.starts_with(p.as_str())) {
                        Some(p) => format!("{p}<loose>"),
                        None => l,
                    },
                )
                .collect()
        };
        if case.ordered {
            assert_eq!(
                loosen(go.lines(i)),
                loosen(rs.lines(i)),
                "stdout differs{}",
                ctx()
            );
        } else {
            assert_eq!(
                loosen(go.sorted_lines(i)),
                loosen(rs.sorted_lines(i)),
                "stdout (multiset) differs{}",
                ctx()
            );
        }
        assert_eq!(go.errors(i), rs.errors(i), "Error lines differ{}", ctx());
    }
    if case.compare_data {
        assert_eq!(
            go.data(),
            rs.data(),
            "database contents differ (case {})",
            case.name
        );
    }
    assert_eq!(
        go.requests(),
        rs.requests(),
        "API requests differ (case {})",
        case.name
    );
    Some((go, rs))
}

/// Run `f` on both sides.
fn both(sides: &Option<(Side, Side)>, f: impl Fn(&Side)) {
    if let Some((go, rs)) = sides {
        f(go);
        f(rs);
    }
}

// ---------------------------------------------------------------------------
// Scenarios: general
// ---------------------------------------------------------------------------

#[test]
fn skip_ghapi_prints_only_the_time() {
    let sides = check(Case::new("skip_all", Pass::None));
    both(&sides, |s| {
        let lines = s.lines(0);
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].starts_with("Compiled "), "{lines:?}");
        assert_eq!(lines[1], "Time: <dur>");
        assert!(s.requests().is_empty());
    });
}

// ---------------------------------------------------------------------------
// Scenarios: licenses
// ---------------------------------------------------------------------------

#[test]
fn licenses_found_not_found_and_already_set() {
    let sides = check(
        Case::new("lic_basic", Pass::Licenses)
            .seed(&seed_repo(501, "org/other", None))
            .seed(&seed_repo(502, "org/licensed", Some("mit")))
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("apache-2.0", "Apache License 2.0"),
                );
                gh.get("/repos/org/other/license", vec![Scripted::not_found()]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Checking license on 2 repos");
        s.expect_line(0, "No license found for: org/other (404)");
        s.expect_line(0, "Processed 2, found 1 licenses, 1 not found, abuses 0");
        assert_eq!(
            s.query(
                "select name, license_key, license_name, license_prob from gha_repos order by name"
            ),
            vec![
                vec![
                    "org/licensed".to_string(),
                    "mit".to_string(),
                    "mit license".to_string(),
                    "100".to_string()
                ],
                vec![
                    "org/other".to_string(),
                    "not_found".to_string(),
                    "Not found".to_string(),
                    "0".to_string()
                ],
                vec![
                    REPO.to_string(),
                    "apache-2.0".to_string(),
                    "Apache License 2.0".to_string(),
                    "100".to_string()
                ],
            ]
        );
        assert_eq!(
            s.column("select updated_at::text from gha_repos where name = 'org/licensed'"),
            vec!["2020-01-01 00:00:00".to_string()]
        );
        assert_eq!(
            s.count("select count(*) from gha_repos where name <> 'org/licensed' and updated_at > '2025-01-01'"),
            2
        );
        assert_eq!(
            s.requests(),
            vec![
                format!("GET /rate_limit accept={V3_ACCEPT} auth=tok1"),
                format!("GET /repos/org/other/license accept={V3_ACCEPT} auth=tok1"),
                format!("GET /repos/org/repo/license accept={V3_ACCEPT} auth=tok1"),
            ]
        );
    });
}

#[test]
fn licenses_force_rechecks_licensed_repos() {
    let sides = check(
        Case::new("lic_force", Pass::Licenses)
            .env("GHA2DB_GHAPIFORCELICENSES", "1")
            .seed(&seed_repo(502, "org/licensed", Some("mit")))
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("apache-2.0", "Apache License 2.0"),
                );
                gh.get_ok(
                    "/repos/org/licensed/license",
                    &license_json(
                        "bsd-3-clause",
                        "BSD 3-Clause \"New\" or \"Revised\" License",
                    ),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Checking license on 2 repos");
        s.expect_line(0, "Processed 2, found 2 licenses, 0 not found, abuses 0");
        assert_eq!(
            s.column("select license_key from gha_repos order by name"),
            vec!["bsd-3-clause".to_string(), "apache-2.0".to_string()]
        );
    });
}

#[test]
fn licenses_debug_prints_the_license() {
    let sides = check(
        Case::new("lic_debug", Pass::Licenses)
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/full", None))
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("mit", "MIT License"),
                );
                gh.get_ok(
                    "/repos/org/full/license",
                    &json!({"name": "LICENSE", "license": {
                        "key": "apache-2.0", "name": "Apache License 2.0", "spdx_id": "Apache-2.0",
                        "url": "https://api.github.com/licenses/apache-2.0",
                        "html_url": "http://choosealicense.com/licenses/apache-2.0/",
                        "featured": true, "description": "A permissive license",
                        "implementation": "Create a text file",
                        "permissions": ["commercial-use", "modifications"], "conditions": [],
                        "body": "Apache License, Version 2.0"}}),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo license:github.License{Key:\"mit\", Name:\"MIT License\", URL:\"https://api.github.com/licenses/mit\", SPDXID:\"MIT\"}",
        );
        s.expect_line(
            0,
            "org/full license:github.License{Key:\"apache-2.0\", Name:\"Apache License 2.0\", URL:\"https://api.github.com/licenses/apache-2.0\", SPDXID:\"Apache-2.0\", HTMLURL:\"http://choosealicense.com/licenses/apache-2.0/\", Featured:true, Description:\"A permissive license\", Implementation:\"Create a text file\", Permissions:[\"commercial-use\" \"modifications\"], Conditions:[], Body:\"Apache License, Version 2.0\"}",
        );
    });
}

#[test]
fn licenses_abuse_403_is_retried() {
    let sides = check(
        Case::new("lic_abuse", Pass::Licenses)
            .seed(&seed_repo(501, "org/other", None))
            .setup(|gh| {
                gh.get(
                    "/repos/org/repo/license",
                    vec![
                        Scripted::abuse(None),
                        Scripted::ok(&license_json("mit", "MIT License")),
                    ],
                );
                gh.get(
                    "/repos/org/other/license",
                    vec![Scripted::error(403, "Forbidden")],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Licenses abuse detected on org/repo, retrying");
        // org/other is always 403: GHA2DB_MAX_GHAPI_RETRY=2 retries, then give up (Go bug 40)
        assert_eq!(
            s.count_prefix(0, "Licenses abuse detected on org/other, retrying"),
            2
        );
        s.expect_line(
            0,
            "Licenses abuse detected on org/other, giving up after 2 retries",
        );
        s.expect_line(0, "Processed 2, found 1 licenses, 0 not found, abuses 3");
        assert_eq!(
            s.column("select coalesce(license_key, '-') from gha_repos order by name"),
            vec!["-".to_string(), "mit".to_string()]
        );
        // every abuse refreshes the rate limits
        assert!(
            s.requests()
                .iter()
                .filter(|r| r.starts_with("GET /rate_limit "))
                .count()
                >= 2
        );
    });
}

#[test]
fn licenses_other_errors_and_null_bodies_skip() {
    let sides = check(
        Case::new("lic_errors", Pass::Licenses)
            .seed(&seed_repo(501, "org/five", None))
            .seed(&seed_repo(502, "org/nolic", None))
            .seed(&seed_repo(503, "org/null", None))
            .seed(&seed_repo(504, "org/gone", None))
            .setup(|gh| {
                gh.get(
                    "/repos/org/five/license",
                    vec![Scripted::error(500, "Server Error")],
                );
                gh.get_ok(
                    "/repos/org/nolic/license",
                    &json!({"name": "LICENSE", "license": null}),
                );
                gh.get(
                    "/repos/org/null/license",
                    vec![Scripted::raw(200, "application/json", "null")],
                );
                gh.get("/repos/org/gone/license", vec![Scripted::hangup()]);
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("mit", "MIT License"),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "No license found for: org/five, skipping (500)");
        s.expect_line(0, "No license found for: org/nolic (nil)");
        s.expect_line(0, "No license found for: org/null (nil)");
        s.expect_line(0, "License API response is null for org/gone, skipping");
        s.expect_line(0, "Processed 5, found 1 licenses, 0 not found, abuses 0");
    });
}

#[test]
fn licenses_low_points_wait_for_the_reset() {
    let sides = check(
        Case::new("lic_wait", Pass::Licenses)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .setup(|gh| {
                gh.get(
                    "/rate_limit",
                    vec![
                        Scripted::ok(&rate_json(5000, 1, 1)),
                        Scripted::ok(&rate_json(5000, 4000, 3600)),
                    ],
                );
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("mit", "MIT License"),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "API limit reached while getting licenses data, waiting <dur>",
        );
        s.expect_line(0, "Processed 1, found 1 licenses, 0 not found, abuses 0");
        assert_eq!(
            s.requests()
                .iter()
                .filter(|r| r.starts_with("GET /rate_limit "))
                .count(),
            2
        );
    });
}

#[test]
fn licenses_low_points_long_reset_aborts() {
    let sides = check(Case::new("lic_abort", Pass::Licenses).setup(|gh| {
        gh.set_default_rate(5000, 1, 3600);
        gh.get_ok(
            "/repos/org/repo/license",
            &license_json("mit", "MIT License"),
        );
    }));
    both(&sides, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Error: API limit reached while getting licenses data, aborting, don't want to wait <dur>",
        );
        s.expect_no_prefix(0, "Processed ");
        assert_eq!(s.requests().len(), 1);
    });
}

#[test]
fn licenses_low_points_long_reset_is_fatal_when_asked() {
    let sides = check(
        Case::new("lic_fatal", Pass::Licenses)
            .env("GHA2DB_GHAPI_ERROR_FATAL", "1")
            .setup(|gh| {
                gh.set_default_rate(5000, 1, 3600);
            }),
    );
    both(&sides, |s| {
        assert_ne!(s.code(0), Some(0));
        assert_eq!(s.errors(0).len(), 1, "{:?}", s.errors(0));
        assert!(s.errors(0)[0].contains(
            "API limit reached while getting licenses data, aborting, don't want to wait "
        ));
    });
}

#[test]
fn licenses_refresh_the_rate_when_the_budget_runs_out() {
    let sides = check(
        Case::new("lic_budget", Pass::Licenses)
            .seed(&seed_repo(501, "org/a", None))
            .seed(&seed_repo(502, "org/b", None))
            .setup(|gh| {
                // allowed = rem / 10 = 1 → a rate refresh after every repo
                gh.set_default_rate(5000, 15, 3600);
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("mit", "MIT License"),
                );
                gh.get_ok("/repos/org/a/license", &license_json("mit", "MIT License"));
                gh.get("/repos/org/b/license", vec![Scripted::not_found()]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Processed 3, found 2 licenses, 1 not found, abuses 0");
        assert_eq!(
            s.requests()
                .iter()
                .filter(|r| r.starts_with("GET /rate_limit "))
                .count(),
            4
        );
    });
}

#[test]
fn licenses_multi_threaded() {
    let mut case = Case::new("lic_mt", Pass::Licenses).mt();
    for i in 0..25 {
        case = case.seed(&seed_repo(600 + i, &format!("org/r{i}"), None));
    }
    let sides = check(case.setup(|gh| {
        gh.get_ok(
            "/repos/org/repo/license",
            &license_json("mit", "MIT License"),
        );
        for i in 0..25 {
            if i % 3 == 0 {
                gh.get(
                    &format!("/repos/org/r{i}/license"),
                    vec![Scripted::not_found()],
                );
            } else {
                gh.get_ok(
                    &format!("/repos/org/r{i}/license"),
                    &license_json("apache-2.0", "Apache License 2.0"),
                );
            }
        }
    }));
    both(&sides, |s| {
        s.expect_line(0, "Checking license on 26 repos");
        s.expect_line(0, "Processed 26, found 17 licenses, 9 not found, abuses 0");
        assert_eq!(
            s.count("select count(*) from gha_repos where license_key = 'apache-2.0'"),
            16
        );
        assert_eq!(
            s.count("select count(*) from gha_repos where license_key = 'not_found'"),
            9
        );
    });
}

// ---------------------------------------------------------------------------
// Scenarios: programming languages
// ---------------------------------------------------------------------------

#[test]
fn langs_found_empty_and_not_found() {
    let sides = check(
        Case::new("langs_basic", Pass::Langs)
            .seed(&seed_repo(501, "org/empty", None))
            .seed(&seed_repo(502, "org/missing", None))
            .seed("insert into gha_repos_langs(repo_name, lang_name, lang_loc, lang_perc, dt) values('org/done', 'Go', 10, 100, '2020-01-01');")
            .seed(&seed_repo(503, "org/done", None))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/languages", &json!({"Go": 1500, "Shell": 400, "Makefile": 100}));
                gh.get_ok("/repos/org/empty/languages", &json!({}));
                gh.get("/repos/org/missing/languages", vec![Scripted::not_found()]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Checking programming languages on 3 repos");
        s.expect_line(0, "No programming languages found for: org/empty (0)");
        s.expect_line(0, "No programming languages found for: org/missing (404)");
        s.expect_line(
            0,
            "Processed 3, found languages on 1 repos, on 2 not found, abuses: 0",
        );
        assert_eq!(
            s.query("select repo_name, lang_name, lang_loc, round(lang_perc::numeric, 3)::text from gha_repos_langs order by 1, 2"),
            vec![
                vec!["org/done".to_string(), "Go".to_string(), "10".to_string(), "100.000".to_string()],
                vec!["org/empty".to_string(), "unknown".to_string(), "0".to_string(), "0.000".to_string()],
                vec!["org/missing".to_string(), "unknown".to_string(), "0".to_string(), "0.000".to_string()],
                vec![REPO.to_string(), "Go".to_string(), "1500".to_string(), "75.000".to_string()],
                vec![REPO.to_string(), "Makefile".to_string(), "100".to_string(), "5.000".to_string()],
                vec![REPO.to_string(), "Shell".to_string(), "400".to_string(), "20.000".to_string()],
            ]
        );
        // the "unknown" marker rows get the column default (now()) for dt
        assert_eq!(
            s.count("select count(*) from gha_repos_langs where dt > '2025-01-01'"),
            5
        );
        assert_eq!(
            s.count("select count(*) from gha_repos_langs where lang_name = 'unknown'"),
            2
        );
    });
}

#[test]
fn langs_force_replaces_and_zero_sum_is_reported() {
    let sides = check(
        Case::new("langs_force", Pass::Langs)
            .env("GHA2DB_GHAPIFORCELANGS", "1")
            .env("GHA2DB_DEBUG", "1")
            .seed("insert into gha_repos_langs(repo_name, lang_name, lang_loc, lang_perc, dt) values('org/repo', 'Perl', 10, 100, '2020-01-01');")
            .seed(&seed_repo(501, "org/zero", None))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/languages", &json!({"Go": 3, "Rust": 1}));
                gh.get_ok("/repos/org/zero/languages", &json!({"Go": 0, "C": 0}));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo languages: map[Go:3 Rust:1]");
        s.expect_line(0, "All BOC sum to 0 for: org/zero");
        s.expect_line(
            0,
            "Processed 2, found languages on 1 repos, on 1 not found, abuses: 0",
        );
        assert_eq!(
            s.query("select lang_name, lang_loc, lang_perc::text from gha_repos_langs where repo_name = 'org/repo' order by 1"),
            vec![
                vec!["Go".to_string(), "3".to_string(), "75".to_string()],
                vec!["Rust".to_string(), "1".to_string(), "25".to_string()],
            ]
        );
    });
}

#[test]
fn langs_errors_abuse_and_hangup() {
    let sides = check(
        Case::new("langs_errors", Pass::Langs)
            .seed(&seed_repo(501, "org/five", None))
            .seed(&seed_repo(502, "org/gone", None))
            .setup(|gh| {
                gh.get(
                    "/repos/org/repo/languages",
                    vec![
                        Scripted::error(403, "Forbidden"),
                        Scripted::ok(&json!({"Go": 10})),
                    ],
                );
                gh.get(
                    "/repos/org/five/languages",
                    vec![Scripted::error(502, "Bad Gateway")],
                );
                gh.get("/repos/org/gone/languages", vec![Scripted::hangup()]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Languages abuse detected on org/repo, retrying");
        s.expect_line(0, "No languages found for: org/five, skipping (502)");
        s.expect_line(0, "Languages API response is null for org/gone, skipping");
        s.expect_line(
            0,
            "Processed 3, found languages on 1 repos, on 0 not found, abuses: 1",
        );
    });
}

#[test]
fn langs_low_points_long_reset_aborts() {
    let sides = check(Case::new("langs_abort", Pass::Langs).setup(|gh| {
        gh.set_default_rate(5000, 1, 3600);
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "Error: API limit reached while getting programming languages data, aborting, don't want to wait <dur>",
        );
        s.expect_no_prefix(0, "Processed ");
    });
}

#[test]
fn langs_multi_threaded() {
    let mut case = Case::new("langs_mt", Pass::Langs).mt();
    for i in 0..25 {
        case = case.seed(&seed_repo(600 + i, &format!("org/r{i}"), None));
    }
    let sides = check(case.setup(|gh| {
        gh.get_ok("/repos/org/repo/languages", &json!({"Go": 10}));
        for i in 0..25 {
            gh.get_ok(
                &format!("/repos/org/r{i}/languages"),
                &json!({"Go": 10 * (i + 1), "Shell": i}),
            );
        }
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "Processed 26, found languages on 26 repos, on 0 not found, abuses: 0",
        );
        // zero-byte languages are stored too (only an all-zero sum is skipped)
        assert_eq!(s.count("select count(*) from gha_repos_langs"), 1 + 25 + 25);
    });
}

// ---------------------------------------------------------------------------
// Scenarios: issue events
// ---------------------------------------------------------------------------

const EVENTS_PART: &str = "ghapi2db.go: Processing 1 repos - GHAPI Events part";

#[test]
fn events_new_timeline_types_are_stored_for_issues_and_prs() {
    let types = [
        "added_to_stack",
        "archived",
        "blocked_by_added",
        "blocked_by_removed",
        "blocking_added",
        "blocking_removed",
        "issue_comment_pinned",
        "issue_comment_unpinned",
        "issue_field_added",
        "issue_field_changed",
        "issue_field_removed",
        "issue_type_removed",
        "relates_to_added",
        "relates_to_removed",
        "removed_from_stack",
    ];
    let mut events = Vec::new();
    let mut prs = Vec::new();
    let mut expected = Vec::new();
    for (i, event_type) in types.iter().enumerate() {
        for is_pr in [false, true] {
            let number = (2 * i + usize::from(is_pr) + 1) as i64;
            let event_id = 5000 + number;
            let mut issue = IssueSpec::new(7000 + number, number);
            if is_pr {
                issue = issue.pr();
                prs.push(issue.clone());
            }
            events.push(issue_event(
                event_id,
                Some(event_type),
                (11, "alice"),
                "2020-05-01T10:00:00Z",
                Some(&issue),
            ));
            expected.push(vec![
                (281474976710656i64 + event_id).to_string(),
                event_type.to_string(),
                event_type.to_string(),
                number.to_string(),
                is_pr.to_string(),
            ]);
        }
    }
    let sides = check(
        Case::new("ev_new_types", Pass::Events)
            .unordered()
            .runs(2)
            .setup(move |gh| {
                gh.get_ok(&events_path(REPO), &json!(events));
                for pr in &prs {
                    gh.get_ok(&pr_path(REPO, pr.number), &pr_json(pr));
                }
            }),
    );
    both(&sides, |s| {
        for run in 0..2 {
            assert_eq!(s.code(run), Some(0));
            assert!(
                !s.outs[run]
                    .stdout_str()
                    .contains("Warning: skipping event type"),
                "{}",
                s.outs[run].stdout_str()
            );
        }
        assert_eq!(
            s.query(
                "select e.id, e.type, p.action, i.number, i.is_pull_request \
                 from gha_events e join gha_payloads p on p.event_id = e.id \
                 join gha_issues i on i.event_id = e.id \
                 where e.id > 281474976710656 order by e.id"
            ),
            expected
        );
        assert_eq!(s.count("select count(*) from gha_payloads"), 30);
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 15);
    });
}

#[test]
fn events_new_issue_and_pr_are_added() {
    let issue = IssueSpec::new(7001, 1)
        .labels(vec![(31, "bug"), (30, "area/api")])
        .assignee((12, "bob"));
    let pr = IssueSpec::new(7002, 2)
        .pr()
        .state("closed")
        .milestone(milestone(41, 1, "v1.0"));
    let pr2 = pr.clone();
    let sides = check(Case::new("ev_new", Pass::Events).setup(move |gh| {
        gh.get_ok(
            &events_path(REPO),
            &json!([
                issue_event(
                    5001,
                    Some("labeled"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&issue)
                ),
                issue_event(
                    5002,
                    Some("closed"),
                    (12, "bob"),
                    "2020-05-02T11:00:00Z",
                    Some(&pr)
                ),
                issue_event(
                    5003,
                    Some("milestoned"),
                    (12, "bob"),
                    "2020-05-02T11:00:00Z",
                    Some(&pr)
                ),
            ]),
        );
        gh.get_ok(&pr_path(REPO, 2), &pr_json(&pr2));
    }));
    both(&sides, |s| {
        s.expect_line(0, EVENTS_PART);
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        s.expect_line(
            0,
            "ghapi2db.go: Processing 1 PRs, 3 issues (3 with date collisions), manual mode: false - GHA part",
        );
        // one PR fetch per issue id, even with two events of the PR
        assert_eq!(
            s.requests()
                .iter()
                .filter(|r| r.contains("/pulls/2 "))
                .count(),
            1
        );
        assert_eq!(
            s.query("select id, event_id, number, state, title, is_pull_request, coalesce(milestone_id::text, '-'), coalesce(assignee_id::text, '-') from gha_issues order by event_id"),
            vec![
                vec!["7001".to_string(), (281474976710656i64 + 5001).to_string(), "1".to_string(), "open".to_string(), "Issue 1".to_string(), "false".to_string(), "-".to_string(), "12".to_string()],
                vec!["7002".to_string(), (281474976710656i64 + 5002).to_string(), "2".to_string(), "closed".to_string(), "PR 2".to_string(), "true".to_string(), "41".to_string(), "-".to_string()],
                vec!["7002".to_string(), (281474976710656i64 + 5003).to_string(), "2".to_string(), "closed".to_string(), "PR 2".to_string(), "true".to_string(), "41".to_string(), "-".to_string()],
            ]
        );
        assert_eq!(
            s.column("select label_id::text from gha_issues_labels order by label_id"),
            vec!["30".to_string(), "31".to_string()]
        );
        assert_eq!(
            s.count("select count(*) from gha_issues_assignees where assignee_id = 12"),
            1
        );
        // the PR itself is stored once (for the latest event of the PR)
        assert_eq!(
            s.query("select event_id::text from gha_pull_requests where id = 7102"),
            vec![vec![(281474976710656i64 + 5003).to_string()]]
        );
        assert_eq!(
            s.count("select count(*) from gha_milestones where id = 41"),
            2
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id > 281474976710656"),
            3
        );
        assert_eq!(s.count("select count(*) from gha_payloads"), 3);
    });
}

#[test]
fn events_existing_state_is_kept_and_changes_reported() {
    let same = IssueSpec::new(7001, 1);
    let changed = IssueSpec::new(7003, 3).state("closed").title("New title");
    let sides = check(
        Case::new("ev_existing", Pass::Events)
            .seed(&seed_issue_row(7001, 281474976710656 + 5001, 1, false))
            .seed(&seed_issue_row(7003, 281474976710656 + 5003, 3, false))
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5001,
                            Some("reopened"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&same)
                        ),
                        issue_event(
                            5003,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-03T10:00:00Z",
                            Some(&changed)
                        ),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db.go: Processing 0 PRs, 2 issues (2 with date collisions), manual mode: false - GHA part",
        );
        assert_eq!(s.count("select count(*) from gha_issues"), 2);
        assert_eq!(
            s.query("select state, title from gha_issues where id = 7003"),
            vec![vec!["closed".to_string(), "New title".to_string()]]
        );
        // the changed issue's row is updated in place and its (missing) event row added
        assert_eq!(
            s.column("select id::text from gha_events where id > 1000"),
            vec![(281474976710656i64 + 5003).to_string()]
        );
    });
}

#[test]
fn events_renamed_unknown_type_and_missing_fields() {
    let issue = IssueSpec::new(7001, 1);
    let other = IssueSpec::new(7004, 4);
    let sides = check(Case::new("ev_filters", Pass::Events).setup(move |gh| {
        gh.get_ok(
            &events_path(REPO),
            &json!([
                issue_event(
                    5001,
                    Some("renamed"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&issue)
                ),
                issue_event(
                    5002,
                    Some("some_new_type"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&other)
                ),
                issue_event(
                    5003,
                    None,
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&other)
                ),
                issue_event(
                    5004,
                    Some("closed"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    None
                ),
                issue_event(5005, Some("closed"), (11, "alice"), OLD, Some(&other)),
            ]),
        );
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "Warning: skipping event type some_new_type for issue org/repo 4",
        );
        s.expect_line(0, "Warning: Skipping event without type");
        s.expect_line(0, "Warning: Skipping event without issue");
        s.expect_line(
            0,
            "ghapi2db.go: Processing 0 PRs, 1 issues (1 with date collisions), manual mode: false - GHA part",
        );
        assert_eq!(
            s.query("select title, event_id from gha_issues"),
            vec![vec![
                "Renamed title".to_string(),
                (281474976710656i64 + 5001).to_string()
            ]]
        );
        // the old event stopped nothing: all events came in one page
        assert_eq!(s.count("select count(*) from gha_events"), 2);
    });
}

#[test]
fn events_duplicate_id_aborts_the_repo_page() {
    let issue = IssueSpec::new(7001, 1);
    let other = IssueSpec::new(7004, 4);
    let sides = check(
        Case::new("ev_dup", Pass::Events)
            .env("GHA2DB_DEBUG", "1")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(
                            5001,
                            Some("reopened"),
                            (11, "alice"),
                            "2020-05-01T11:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(
                            5002,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T12:00:00Z",
                            Some(&other)
                        ),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "Processing org/repo issue number 1, event: closed, date: 2020-05-01 10:00:00",
        );
        s.expect_line(
            0,
            "Note: duplicate GH event 5001, [7001 2], [org/repo org/repo]",
        );
        // the goroutine returns on the duplicate: the third event is never processed
        s.expect_no_line(
            0,
            "Processing org/repo issue number 4, event: closed, date: 2020-05-01 12:00:00",
        );
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
    });
}

#[test]
fn events_paging_stops_at_old_events() {
    let issue = IssueSpec::new(7001, 1);
    let old = IssueSpec::new(7005, 5);
    let base = format!("{}?per_page=100", events_path(REPO));
    let sides = check(
        Case::new("ev_paging", Pass::Events)
            .env("GHA2DB_DEBUG", "1")
            .setup(move |gh| {
                gh.get(
                    &format!("{}?per_page=100", events_path(REPO)),
                    vec![Scripted::ok(&json!([issue_event(
                        5001,
                        Some("closed"),
                        (11, "alice"),
                        "2020-05-03T10:00:00Z",
                        Some(&issue)
                    ),]))
                    .paged(&base, 1, 3)],
                );
                gh.get(
                    &format!("{}?page=2&per_page=100", events_path(REPO)),
                    vec![Scripted::ok(&json!([
                        issue_event(
                            5002,
                            Some("reopened"),
                            (11, "alice"),
                            "2020-05-02T10:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(5003, Some("closed"), (11, "alice"), OLD, Some(&old)),
                    ]))
                    .paged(&base, 2, 3)],
                );
                gh.get(
                    &format!("{}?page=3&per_page=100", events_path(REPO)),
                    vec![Scripted::ok(&json!([issue_event(
                        5004,
                        Some("closed"),
                        (11, "alice"),
                        OLD,
                        Some(&old)
                    ),]))
                    .paged(&base, 3, 3)],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        s.expect_line(0, "org/repo: [2020-05-03 10:00:00 +0000 UTC - 2020-05-03 10:00:00 +0000 UTC] < <recent>: false");
        s.expect_line(0, "org/repo: [2010-01-01 00:00:00 +0000 UTC - 2020-05-02 10:00:00 +0000 UTC] < <recent>: true");
        assert!(s
            .requests()
            .iter()
            .any(|r| r.starts_with("GET /repos/org/repo/issues/events?page=2&per_page=100 ")));
        assert!(!s.requests().iter().any(|r| r.contains("page=3")));
        assert_eq!(s.count("select count(*) from gha_issues"), 2);
    });
}

#[test]
fn events_two_pages_when_all_recent() {
    let issue = IssueSpec::new(7001, 1);
    let base = format!("{}?per_page=100", events_path(REPO));
    let sides = check(Case::new("ev_two_pages", Pass::Events).setup(move |gh| {
        gh.get(
            &format!("{}?per_page=100", events_path(REPO)),
            vec![Scripted::ok(&json!([issue_event(
                5001,
                Some("closed"),
                (11, "alice"),
                "2020-05-03T10:00:00Z",
                Some(&issue)
            ),]))
            .paged(&base, 1, 2)],
        );
        gh.get(
            &format!("{}?page=2&per_page=100", events_path(REPO)),
            vec![Scripted::ok(&json!([issue_event(
                5002,
                Some("reopened"),
                (11, "alice"),
                "2020-05-02T10:00:00Z",
                Some(&issue)
            ),]))
            .paged(&base, 2, 2)],
        );
    }));
    both(&sides, |s| {
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        assert_eq!(s.count("select count(*) from gha_issues"), 2);
    });
}

#[test]
fn events_empty_page_debug_uses_now() {
    let sides = check(
        Case::new("ev_empty", Pass::Events)
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                gh.get_ok(&events_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        // min = time.Now() (no events), max = the recent date
        let lines = s.lines(0);
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("org/repo: [<now> - 20")
                    && l.ends_with("] < <recent>: false")),
            "{lines:#?}"
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 1");
        s.expect_line(
            0,
            "ghapi2db.go: Processing 0 PRs, 0 issues (0 with date collisions), manual mode: false - GHA part",
        );
    });
}

#[test]
fn events_date_range_filters() {
    let issue = IssueSpec::new(7001, 1);
    let sides = check(
        Case::new("ev_dtrange", Pass::Events)
            .env("DTFROM", "2020-05-02")
            .env("DTTO", "2020-05-03")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(
                            5002,
                            Some("reopened"),
                            (11, "alice"),
                            "2020-05-02T10:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(
                            5003,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-04T10:00:00Z",
                            Some(&issue)
                        ),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.column("select event_id::text from gha_issues"),
            vec![(281474976710656i64 + 5002).to_string()]
        );
    });
}

#[test]
fn events_single_issue_milestone_and_repo_filters() {
    let i1 = IssueSpec::new(7001, 1).milestone(milestone(41, 1, "v1.0"));
    let i2 = IssueSpec::new(7002, 2).milestone(milestone(42, 2, "v2.0"));
    let i3 = IssueSpec::new(7003, 3);
    let sides = check(
        Case::new("ev_single", Pass::Events)
            .env("MILESTONE", "v1.0")
            .env("ISSUE", "1")
            .env("REPO", REPO)
            .seed(&seed_event(
                1001,
                "PushEvent",
                "org/other",
                501,
                (12, "bob"),
                "2020-02-02T10:00:00Z",
            ))
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&i1)
                        ),
                        issue_event(
                            5002,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&i2)
                        ),
                        issue_event(
                            5003,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&i3)
                        ),
                    ]),
                );
                gh.get_ok(&events_path("org/other"), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 2 repos - GHAPI Events part");
        s.expect_line(0, "GH Repo Events/PRs API calls: 1");
        assert!(!s.requests().iter().any(|r| r.contains("org/other")));
        assert_eq!(
            s.column("select id::text from gha_issues"),
            vec!["7001".to_string()]
        );
    });
}

#[test]
fn events_skip_issues_or_prs() {
    let issue = IssueSpec::new(7001, 1);
    let pr = IssueSpec::new(7002, 2).pr();
    let pr2 = pr.clone();
    let mk = |name: &'static str, var: &'static str| {
        let issue = issue.clone();
        let pr = pr.clone();
        let pr2 = pr2.clone();
        Case::new(name, Pass::Events)
            .env(var, "1")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(
                            5002,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&pr)
                        ),
                    ]),
                );
                gh.get_ok(&pr_path(REPO, 2), &pr_json(&pr2));
            })
    };
    let sides = check(mk("ev_skip_issues", "GHA2DB_GHAPISKIPISSUES"));
    both(&sides, |s| {
        // the PR is still fetched, but SyncIssuesState skips everything with SkipAPIIssues
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        s.expect_line(
            0,
            "ghapi2db.go: Processing 1 PRs, 1 issues (1 with date collisions), manual mode: false - GHA part",
        );
        assert_eq!(s.count("select count(*) from gha_issues"), 0);
        // …but not the PR part
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 1);
    });
    let sides = check(mk("ev_skip_prs", "GHA2DB_GHAPISKIPPRS"));
    both(&sides, |s| {
        s.expect_line(0, "GH Repo Events/PRs API calls: 1");
        assert_eq!(
            s.column("select id::text from gha_issues"),
            vec!["7001".to_string()]
        );
        assert!(!s.requests().iter().any(|r| r.contains("/pulls/")));
    });
}

#[test]
fn events_not_found_repo_warns() {
    let sides = check(Case::new("ev_404", Pass::Events).setup(|gh| {
        gh.get(&events_path(REPO), vec![Scripted::not_found()]);
    }));
    both(&sides, |s| {
        s.expect_prefix(0, "Not found (Issues.ListRepositoryEvents) for ");
        s.expect_line(0, "Warning: not found: org/repo");
        s.expect_line(0, "GH Repo Events/PRs API calls: 1");
    });
}

#[test]
fn events_abuse_then_ok() {
    let issue = IssueSpec::new(7001, 1);
    let sides = check(
        Case::new("ev_abuse", Pass::Events)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .setup(move |gh| {
                gh.get(
                    &events_path(REPO),
                    vec![
                        Scripted::abuse(Some(1)),
                        Scripted::ok(&json!([issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        )])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_prefix(0, "Abuse detected (Issues.ListRepositoryEvents) for ");
        s.expect_line(0, "GitHub API abuse detected (issues events), wait <dur>");
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
    });
}

#[test]
fn events_exhausted_token_is_retried_on_the_next_one() {
    // Bug 65 part 2: the legacy passes picked one token from the `/rate_limit`
    // hint and, since that view no longer reflects the real usage, kept
    // hitting an exhausted token until `GHA2DB_MAX_GHAPI_RETRY` and dropped
    // the repository (`Rate limit (Issues.ListRepositoryEvents) for …` ×N on
    // prod). They go through the answer-driven picker now: tok1 answers
    // "rate limit exceeded", the page is repeated with tok2 at once - no
    // rate-limit line, no lost retry, one API call counted per answer.
    let issue = IssueSpec::new(7001, 1);
    let sides = check(
        Case::new("ev_stale_tok", Pass::Events)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .oauth(Some("tok1,tok2"))
            .setup(move |gh| {
                gh.set_rate(Some("tok1"), 5000, 4000, 3600);
                gh.set_rate(Some("tok2"), 5000, 3000, 3600);
                gh.get(
                    &events_path(REPO),
                    vec![
                        Scripted::rate_limited(5000, 3600),
                        Scripted::ok(&json!([issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        )])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "token 0 exhausted until <now> (1 tokens left)");
        s.expect_line(0, "GH Repo Events/PRs API calls: 1");
        assert!(
            !s.lines(0)
                .iter()
                .any(|l| l.starts_with("Rate limit (") || l.contains("API limit reached")),
            "{:#?}",
            s.lines(0)
        );
        let api: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| !r.starts_with("GET /rate_limit "))
            .collect();
        assert_eq!(
            api,
            vec![
                format!(
                    "GET {}?per_page=100 accept={V3_ACCEPT} auth=tok1",
                    events_path(REPO)
                ),
                format!(
                    "GET {}?per_page=100 accept={V3_ACCEPT} auth=tok2",
                    events_path(REPO)
                ),
            ]
        );
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
    });
}

#[test]
fn licenses_exhausted_token_is_retried_on_the_next_one() {
    // Bug 65 part 2 for the licenses/languages passes: an exhausted token is
    // not an "abuse" to retry on - the request moves to the next token and
    // the license is stored on the first try.
    let sides = check(
        Case::new("lic_stale_tok", Pass::Licenses)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .oauth(Some("tok1,tok2"))
            .setup(|gh| {
                gh.set_rate(Some("tok1"), 5000, 4000, 3600);
                gh.set_rate(Some("tok2"), 5000, 3000, 3600);
                gh.get(
                    "/repos/org/repo/license",
                    vec![
                        Scripted::rate_limited(5000, 3600),
                        Scripted::ok(&license_json("mit", "MIT License")),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "token 0 exhausted until <now> (1 tokens left)");
        s.expect_line(0, "Processed 1, found 1 licenses, 0 not found, abuses 0");
        s.expect_no_prefix(0, "Licenses abuse detected");
        let api: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| !r.starts_with("GET /rate_limit "))
            .collect();
        assert_eq!(
            api,
            vec![
                format!("GET /repos/org/repo/license accept={V3_ACCEPT} auth=tok1"),
                format!("GET /repos/org/repo/license accept={V3_ACCEPT} auth=tok2"),
            ]
        );
        assert_eq!(
            s.column("select license_key from gha_repos where name = 'org/repo'"),
            vec!["mit".to_string()]
        );
    });
}

#[test]
fn events_server_errors_exhaust_retries() {
    let sides = check(Case::new("ev_502", Pass::Events).setup(|gh| {
        gh.get(
            &events_path(REPO),
            vec![Scripted::error(502, "Server Error")],
        );
    }));
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(0, "Server Error (Issues.ListRepositoryEvents) for "),
            2
        );
        s.expect_line(
            0,
            "Error: GetRateLimit call failed 2 times while getting events, aborting",
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        // not a clean run: the lost call is named and the exit status is 3
        s.expect_line(0, &lost_calls(1, "org/repo issue events"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_server_errors_fatal_when_asked() {
    let sides = check(
        Case::new("ev_502_fatal", Pass::Events)
            .env("GHA2DB_GHAPI_ERROR_FATAL", "1")
            .setup(|gh| {
                gh.get(
                    &events_path(REPO),
                    vec![Scripted::error(502, "Server Error")],
                );
            }),
    );
    both(&sides, |s| {
        assert_ne!(s.code(0), Some(0));
        assert!(
            s.errors(0)
                .iter()
                .any(|e| e
                    .contains("GetRateLimit call failed 2 times while getting events, aborting")),
            "{:?}",
            s.errors(0)
        );
    });
}

#[test]
fn events_server_error_no_longer_exits_zero() {
    // A 500 (like a 503 or 504) used to end the whole tool at once with status 0
    // ("... non fatal, exiting 0 status"): every other repository and pass was lost without a
    // trace. It is tried again like a 502 and, when that does not help, reported.
    let sides = check(Case::new("ev_500", Pass::Events).setup(|gh| {
        gh.get(
            &events_path(REPO),
            vec![Scripted::error(500, "Internal Server Error")],
        );
    }));
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(0, "Server Error (Issues.ListRepositoryEvents) for "),
            2
        );
        s.expect_no_prefix(0, "<bin> error: ");
        s.expect_line(
            0,
            "Error: GetRateLimit call failed 2 times while getting events, aborting",
        );
        // the pass runs to its end
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        s.expect_line(0, &lost_calls(1, "org/repo issue events"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_low_points_wait_then_abort() {
    let sides = check(
        Case::new("ev_low_points", Pass::Events)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .setup(|gh| {
                gh.get(
                    "/rate_limit",
                    vec![
                        Scripted::ok(&rate_json(5000, 1, 1)),
                        Scripted::ok(&rate_json(5000, 1, 3600)),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "API limit reached while getting events data, waiting <dur> (0)",
        );
        s.expect_line(0, "Error: API limit reached while getting issues events data, aborting, don't want to wait <dur>");
        s.expect_line(0, "GH Repo Events/PRs API calls: 0");
    });
}

/// Events of one issue and one PR (the PR is fetched with `PullRequests.Get`).
fn rate_limits_cache_events(gh: &FakeGitHub) {
    let issue = IssueSpec::new(7001, 1);
    let pr = IssueSpec::new(7002, 2).pr().state("closed");
    gh.get_ok(
        &events_path(REPO),
        &json!([
            issue_event(
                5001,
                Some("closed"),
                (11, "alice"),
                "2020-05-01T10:00:00Z",
                Some(&issue)
            ),
            issue_event(
                5002,
                Some("closed"),
                (12, "bob"),
                "2020-05-02T11:00:00Z",
                Some(&pr)
            ),
        ]),
    );
    gh.get_ok(&pr_path(REPO, 2), &pr_json(&pr));
}

fn rate_limit_requests(s: &Side, token: &str) -> usize {
    s.requests()
        .iter()
        .filter(|r| r == &&format!("GET /rate_limit accept={V3_ACCEPT} auth={token}"))
        .count()
}

/// The logged requests without the `/rate_limit` polls (sorted like
/// `Side::requests`).
fn api_requests(s: &Side) -> Vec<String> {
    s.requests()
        .into_iter()
        .filter(|r| !r.starts_with("GET /rate_limit "))
        .collect()
}

/// Bug 65: every API call of a restore pass picks the token with the most
/// remaining points as seen in the `X-RateLimit-*` headers of the answers
/// (`GET /rate_limit` no longer reflects the real usage), so `/rate_limit` is
/// only polled at the pass start (and every 20 repositories, for the progress
/// line) - never before an API call.
fn assert_polled_once(s: &Side, token: &str) {
    assert_eq!(rate_limit_requests(s, token), 1, "{:#?}", s.requests());
}

#[test]
fn rate_limits_cache_polls_every_token_once() {
    // Without the cache every API call is preceded by one `/rate_limit` call
    // per token; with it the tokens are polled once (concurrently) and the
    // cached points (minus one per served call) drive the token choice.
    let sides = check(
        Case::new("rlc_once", Pass::Events)
            .env("GHA2DB_GHAPI_RATE_LIMITS_CACHE", "3600")
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .oauth(Some("tok1,tok2"))
            .setup(|gh| {
                gh.set_rate(Some("tok1"), 5000, 4000, 3600);
                gh.set_rate(Some("tok2"), 5000, 4500, 1800);
                rate_limits_cache_events(gh);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        assert_eq!(rate_limit_requests(s, "tok1"), 1, "{:#?}", s.requests());
        assert_eq!(rate_limit_requests(s, "tok2"), 1, "{:#?}", s.requests());
        // the cached hint drives the pre-checks only; the requests go through
        // the answer-driven picker (bug 65 part 2), which tries every token
        // once before following the `X-RateLimit-Remaining` of the answers:
        // the listing takes tok1 (none seen yet), the PR fetch the unseen tok2
        let api: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| !r.starts_with("GET /rate_limit "))
            .collect();
        assert_eq!(
            api,
            vec![
                format!(
                    "GET {}?per_page=100 accept={V3_ACCEPT} auth=tok1",
                    events_path(REPO)
                ),
                format!("GET {} accept={V3_ACCEPT} auth=tok2", pr_path(REPO, 2)),
            ]
        );
        // cached serves see one point less for the hinted token each time
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 1, limits: [5000 5000], remaining: [4000 4500], reset: ",
        );
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 1, limits: [5000 5000], remaining: [4000 4499], reset: ",
        );
        assert_eq!(s.count("select count(*) from gha_issues"), 2);
    });
}

#[test]
fn rate_limits_cache_switches_tokens_as_points_are_used() {
    // tok1: 3 points, tok2: 2 points (resets sooner): the first call takes
    // tok1 (3 → 2), the second one is a tie decided by the shorter reset
    // (tok2, 2 → 1), the third one takes tok1 again (2 → 1) and a cache that
    // says the best token has `GHA2DB_MIN_GHAPI_POINTS` (1) points left is
    // not used - GitHub is polled again.
    let sides = check(
        Case::new("rlc_switch", Pass::Events)
            .env("GHA2DB_GHAPI_RATE_LIMITS_CACHE", "3600")
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .oauth(Some("tok1,tok2"))
            .setup(|gh| {
                gh.set_rate(Some("tok1"), 5000, 3, 3600);
                gh.set_rate(Some("tok2"), 5000, 2, 1800);
                rate_limits_cache_events(gh);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        let reqs = s.requests();
        assert!(
            reqs.contains(&format!(
                "GET {}?per_page=100 accept={V3_ACCEPT} auth=tok1",
                events_path(REPO)
            )),
            "{reqs:#?}"
        );
        assert!(
            reqs.contains(&format!(
                "GET {} accept={V3_ACCEPT} auth=tok2",
                pr_path(REPO, 2)
            )),
            "{reqs:#?}"
        );
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 0, limits: [5000 5000], remaining: [3 2], reset: ",
        );
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 1, limits: [5000 5000], remaining: [2 2], reset: ",
        );
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 0, limits: [5000 5000], remaining: [2 1], reset: ",
        );
        // the 4th call finds `[1 1]` in the cache → polled again (tokens are static in the fake)
        assert_eq!(rate_limit_requests(s, "tok1"), 2, "{reqs:#?}");
        assert_eq!(rate_limit_requests(s, "tok2"), 2, "{reqs:#?}");
    });
}

#[test]
fn rate_limits_cache_repolls_after_waiting_for_the_reset() {
    // Exhausted points are never served from the cache: the reset wait is
    // followed by a fresh poll, then the healthy result is cached.
    let sides = check(
        Case::new("rlc_wait", Pass::Events)
            .env("GHA2DB_GHAPI_RATE_LIMITS_CACHE", "3600")
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .setup(|gh| {
                gh.get(
                    "/rate_limit",
                    vec![
                        Scripted::ok(&rate_json(5000, 1, 1)),
                        Scripted::ok(&rate_json(5000, 4000, 3600)),
                    ],
                );
                rate_limits_cache_events(gh);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "API limit reached while getting events data, waiting <dur> (0)",
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 0, limits: [5000], remaining: [1], reset: ",
        );
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 0, limits: [5000], remaining: [4000], reset: ",
        );
        s.expect_prefix(
            0,
            "GetRateLimits: hint: 0, limits: [5000], remaining: [3999], reset: ",
        );
        assert_eq!(rate_limit_requests(s, "tok1"), 2, "{:#?}", s.requests());
        assert_eq!(s.count("select count(*) from gha_issues"), 2);
    });
}

#[test]
fn rate_limits_cache_invalidated_on_abuse() {
    // An abuse/rate limit error drops the cache, so the retry polls GitHub
    // instead of trusting the (now stale) cached points.
    let issue = IssueSpec::new(7001, 1);
    let sides = check(
        Case::new("rlc_abuse", Pass::Events)
            .env("GHA2DB_GHAPI_RATE_LIMITS_CACHE", "3600")
            .setup(move |gh| {
                gh.get(
                    &events_path(REPO),
                    vec![
                        Scripted::abuse(Some(1)),
                        Scripted::ok(&json!([issue_event(
                            5001,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        )])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_prefix(0, "Abuse detected (Issues.ListRepositoryEvents) for ");
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        assert_eq!(rate_limit_requests(s, "tok1"), 2, "{:#?}", s.requests());
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
    });
}

#[test]
fn rate_limits_cache_disabled_polls_before_every_call() {
    // `GHA2DB_GHAPI_RATE_LIMITS_CACHE=0` (the harness default) keeps the
    // original behaviour: one `/rate_limit` call per token before every API
    // call (2 API calls + the closing summary).
    let sides = check(
        Case::new("rlc_off", Pass::Events)
            .oauth(Some("tok1,tok2"))
            .setup(rate_limits_cache_events),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        assert!(rate_limit_requests(s, "tok1") >= 3, "{:#?}", s.requests());
        assert_eq!(
            rate_limit_requests(s, "tok1"),
            rate_limit_requests(s, "tok2"),
            "{:#?}",
            s.requests()
        );
    });
}

#[test]
fn events_pr_fetch_errors() {
    let pr = IssueSpec::new(7002, 2).pr();
    let pr_b = pr.clone();
    let pr_c = pr.clone();
    let issue = IssueSpec::new(7003, 3);
    let issue_b = issue.clone();
    // bug 69: a deleted PR (404) used to be retried like a transient error and then the whole
    // repository was given up ("GetRateLimit call failed ... while getting PR, aborting")
    let sides = check(Case::new("ev_pr_404", Pass::Events).setup(move |gh| {
        gh.get_ok(
            &events_path(REPO),
            &json!([
                issue_event(
                    5002,
                    Some("closed"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&pr)
                ),
                // an event after the deleted PR's one on the same page
                issue_event(
                    5003,
                    Some("labeled"),
                    (11, "alice"),
                    "2020-05-01T09:00:00Z",
                    Some(&issue)
                ),
            ]),
        );
        gh.get(&pr_path(REPO, 2), vec![Scripted::not_found()]);
    }));
    both(&sides, |s| {
        // reported once, naming the PR (not the bare repository config), not retried
        assert_eq!(
            s.count_prefix(
                0,
                "Not found (PullRequests.Get) for {Repo: org/repo, Number: 2, IssueID: 7002, EventID: <evid>, EventType: closed, Pr: true, "
            ),
            1
        );
        s.expect_no_prefix(0, "Error: GetRateLimit call failed");
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        // the repository's remaining events are still processed: both issues are synced,
        // the deleted PR without PR data
        s.expect_line(
            0,
            "ghapi2db.go: Processing 0 PRs, 2 issues (2 with date collisions), manual mode: false - GHA part",
        );
        assert_eq!(
            s.column("select id::text from gha_issues order by id"),
            vec!["7002".to_string(), "7003".to_string()]
        );
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 0);
    });
    // 410 (the PR was deleted) is handled the same way
    let sides = check(Case::new("ev_pr_410", Pass::Events).setup(move |gh| {
        gh.get_ok(
            &events_path(REPO),
            &json!([
                issue_event(
                    5002,
                    Some("closed"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&pr_c)
                ),
                issue_event(
                    5003,
                    Some("labeled"),
                    (11, "alice"),
                    "2020-05-01T09:00:00Z",
                    Some(&issue_b)
                ),
            ]),
        );
        gh.get(
            &pr_path(REPO, 2),
            vec![Scripted::error(410, "This issue was deleted")],
        );
    }));
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(
                0,
                "Issue was deleted (PullRequests.Get) for {Repo: org/repo, Number: 2, IssueID: 7002, "
            ),
            1
        );
        s.expect_no_prefix(0, "Error: GetRateLimit call failed");
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        assert_eq!(
            s.column("select id::text from gha_issues order by id"),
            vec!["7002".to_string(), "7003".to_string()]
        );
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 0);
    });
    // a server error is retried; when that does not help the pull request is left out, the
    // repository's events (this one included) are kept and the run does not end with status 0
    let sides = check(Case::new("ev_pr_502", Pass::Events).setup(move |gh| {
        gh.get_ok(
            &events_path(REPO),
            &json!([issue_event(
                5002,
                Some("closed"),
                (11, "alice"),
                "2020-05-01T10:00:00Z",
                Some(&pr_b)
            )]),
        );
        gh.get(
            &pr_path(REPO, 2),
            vec![Scripted::error(502, "Server Error")],
        );
    }));
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(
                0,
                "Server Error (PullRequests.Get) for {Repo: org/repo, Number: 2, IssueID: 7002, "
            ),
            2
        );
        s.expect_no_prefix(0, "Error: GetRateLimit call failed");
        assert_eq!(
            s.count_prefix(
                0,
                "Error: getting the PR failed 2 times, its events are kept: {Repo: org/repo, Number: 2, IssueID: 7002, "
            ),
            1
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 3");
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 0);
        s.expect_line(0, &lost_calls(1, "org/repo pull request 2"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_github_debug_output() {
    let pr = IssueSpec::new(7002, 2).pr();
    let pr2 = pr.clone();
    let sides = check(
        Case::new("ev_ghdebug", Pass::Events)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .env("GHA2DB_DEBUG", "2")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([issue_event(
                        5002,
                        Some("closed"),
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        Some(&pr)
                    )]),
                );
                gh.get_ok(&pr_path(REPO, 2), &pr_json(&pr2));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "Issues Repo Events Try: 0, rem: [4999], waitPeriod: [<dur>], hint: 0",
        );
        s.expect_line(
            0,
            "API call for issues events org/repo (1), remaining GHAPI points [4999], hint: 0",
        );
        s.expect_line(
            0,
            "Get PR Try: 0, rem: [4999], waitPeriod: [<dur>], hint: 0",
        );
        s.expect_line(
            0,
            "API call for org/repo PR: 2, remaining GHAPI points [4999], hint: 0",
        );
        s.expect_prefix(0, "Processing {Repo: org/repo, Number: 2, IssueID: 7002, EventID: <evid>, EventType: closed, Pr: true");
        s.expect_line(
            0,
            "GHA Issue ID '7002' --> PR ID 7102, updated 2020-04-02 09:00:00 +0000 UTC",
        );
        s.expect_line(0, "Final GHAPI threads join");
    });
}

#[test]
fn events_multi_threaded_many_repos() {
    let mut case = Case::new("ev_mt", Pass::Events).mt().no_data_compare();
    for i in 0..12 {
        case = case.seed(&seed_event(
            2000 + i,
            "PushEvent",
            &format!("org/r{i}"),
            600 + i,
            (11, "alice"),
            "2020-02-02T10:00:00Z",
        ));
    }
    let sides = check(case.setup(|gh| {
        gh.get_ok(&events_path(REPO), &json!([]));
        for i in 0..12 {
            let issue = IssueSpec::new(8000 + i, i + 1).repo(&format!("org/r{i}"));
            gh.get_ok(
                &events_path(&format!("org/r{i}")),
                &json!([issue_event(
                    6000 + i,
                    Some("closed"),
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    Some(&issue)
                )]),
            );
        }
    }));
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 13 repos - GHAPI Events part");
        s.expect_line(0, "GH Repo Events/PRs API calls: 13");
        assert_eq!(s.count("select count(*) from gha_issues"), 12);
        assert_eq!(
            s.count("select count(distinct dup_repo_name) from gha_issues"),
            12
        );
    });
}

// ---------------------------------------------------------------------------
// Scenarios: commits enrichment
// ---------------------------------------------------------------------------

const SHA1: &str = "1111111111111111111111111111111111111111";
const SHA2: &str = "2222222222222222222222222222222222222222";
const SHA3: &str = "3333333333333333333333333333333333333333";

fn commits_path(repo: &str) -> String {
    format!("/repos/{repo}/commits")
}

fn commits_seed() -> String {
    // two commits with an author email (the autofetch range starts 2 minutes
    // before the newest of them) and a newer one without
    let mut s = seed_commit(
        SHA1,
        1000,
        "Alice A",
        "alice@example.com",
        "2020-03-01T10:00:00Z",
    );
    s.push_str(&seed_commit(
        SHA2,
        1000,
        "Bob B",
        "bob@example.com",
        "2020-03-01T11:00:00Z",
    ));
    s.push_str(&seed_commit(
        SHA3,
        1000,
        "Carol C",
        "",
        "2020-03-01T12:00:00Z",
    ));
    s
}

#[test]
fn commits_enrich_existing_with_autofetch_range() {
    let sides = check(
        Case::new("cm_enrich", Pass::Commits)
            .env("GHA2DB_DEBUG", "1")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(
                    &commits_path(REPO),
                    &json!([
                        CommitSpec::new(SHA3)
                            .author(Some((13, "carol")), "Carol C", "carol@example.com")
                            .committer(Some((11, "alice")), "Alice A", "alice@example.com")
                            .date("2020-03-01T12:00:00Z")
                            .json(),
                        CommitSpec::new(SHA2)
                            .author(Some((12, "bob")), "Bob B", "bob@example.com")
                            .committer(Some((12, "bob")), "Bob B", "bob@example.com")
                            .date("2020-03-01T11:00:00Z")
                            .json(),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 1 repos - GHAPI commits part");
        s.expect_line(0, "org/repo: 2020-03-01 10:58:00 - 2020-03-01 12:02:00");
        s.expect_line(0, "org/repo: processing 2 commits, page 1");
        // carol is unknown in gha_actors → hashed id ≠ API id → inserted
        s.expect_line(0, "DB Author ID: -5783588138700960654 != API Author ID: 13, SHA: 3333333333333333333333333333333333333333, login: carol");
        s.expect_line(0, "GH Commits API calls: 1");
        assert!(s.requests().iter().any(|r| r.starts_with(
            "GET /repos/org/repo/commits?per_page=100&since=2020-03-01T10%3A58%3A00Z&until=2020-03-01T12%3A02%3A00Z "
        )), "{:?}", s.requests());
        assert_eq!(
            s.query("select sha, author_name, author_email, committer_name, committer_email, coalesce(author_id::text, '-'), coalesce(committer_id::text, '-'), coalesce(dup_author_login, '-'), coalesce(dup_committer_login, '-') from gha_commits order by sha"),
            vec![
                vec![SHA1.to_string(), "Alice A".to_string(), "alice@example.com".to_string(), "".to_string(), "".to_string(), "-".to_string(), "-".to_string(), "".to_string(), "".to_string()],
                vec![SHA2.to_string(), "Bob B".to_string(), "bob@example.com".to_string(), "Bob B".to_string(), "bob@example.com".to_string(), "12".to_string(), "12".to_string(), "bob".to_string(), "bob".to_string()],
                vec![SHA3.to_string(), "Carol C".to_string(), "carol@example.com".to_string(), "Alice A".to_string(), "alice@example.com".to_string(), "13".to_string(), "11".to_string(), "carol".to_string(), "alice".to_string()],
            ]
        );
        assert_eq!(
            s.query("select id, login, name from gha_actors where id = 13"),
            vec![vec![
                "13".to_string(),
                "carol".to_string(),
                "Carol C".to_string()
            ]]
        );
        assert_eq!(
            s.query("select actor_id, email, origin from gha_actors_emails order by 1, 2"),
            vec![
                vec![
                    "11".to_string(),
                    "alice@example.com".to_string(),
                    "1".to_string()
                ],
                vec![
                    "12".to_string(),
                    "bob@example.com".to_string(),
                    "1".to_string()
                ],
                vec![
                    "13".to_string(),
                    "carol@example.com".to_string(),
                    "1".to_string()
                ],
            ]
        );
        assert_eq!(
            s.query("select actor_id, name, origin from gha_actors_names order by 1, 2"),
            vec![
                vec!["11".to_string(), "Alice A".to_string(), "1".to_string()],
                vec!["12".to_string(), "Bob B".to_string(), "1".to_string()],
                vec!["13".to_string(), "Carol C".to_string(), "1".to_string()],
            ]
        );
    });
}

#[test]
fn commits_without_gha_commits_skip_the_repo() {
    let sides = check(
        Case::new("cm_norange", Pass::Commits)
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo: no date from");
        s.expect_line(0, "GH Commits API calls: 0");
        assert!(
            !s.requests().iter().any(|r| r.contains("/repos/")),
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn commits_no_autofetch_uses_the_recent_date() {
    let sides = check(
        Case::new("cm_noauto", Pass::Commits)
            .env("GHA2DB_NO_AUTOFETCHCOMMITS", "1")
            .env("GHA2DB_DEBUG", "2")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(
                    &commits_path(REPO),
                    &json!([
                        CommitSpec::new(SHA1).date("2020-03-01T10:00:30Z").json(),
                        CommitSpec::new("9999999999999999999999999999999999999999").json(),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "GHA GHAPI time difference for sha 1111111111111111111111111111111111111111: <dur>",
        );
        s.expect_line(0, "SHA 9999999999999999999999999999999999999999 not found");
        s.expect_line(0, "GH Commits API calls: 1");
        assert!(
            s.requests()
                .iter()
                .any(|r| r.starts_with("GET /repos/org/repo/commits?per_page=100&since=<recent> ")),
            "{:?}",
            s.requests()
        );
        // the unknown sha still records the author's email/name
        assert_eq!(
            s.count("select count(*) from gha_actors_emails where actor_id = 11"),
            1
        );
        assert_eq!(s.count("select count(*) from gha_commits"), 3);
    });
}

#[test]
fn commits_date_range_from_env() {
    let sides = check(
        Case::new("cm_dtrange", Pass::Commits)
            .env("DTFROM", "2020-03-01 09:00:00")
            .env("DTTO", "2020-03-01T13:00:00Z")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([CommitSpec::new(SHA1).json()]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Commits API calls: 1");
        assert!(s.requests().iter().any(|r| r.starts_with(
            "GET /repos/org/repo/commits?per_page=100&since=2020-03-01T09%3A00%3A00Z&until=2020-03-01T13%3A00%3A00Z "
        )), "{:?}", s.requests());
        // the by-SHA enrichment is not part of the DTFROM/DTTO debugging mode
        s.expect_line(
            0,
            "GH Commits by SHA API calls: 0, id-less commits: 0, with author: 0, with committer: 0",
        );
        assert!(
            !s.requests().iter().any(|r| r.contains("/commits/")),
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn commits_author_name_mismatch_and_missing_users() {
    let sides = check(
        Case::new("cm_mismatch", Pass::Commits)
            .env("GHA2DB_DEBUG", "1")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(
                    &commits_path(REPO),
                    &json!([
                        // no GitHub users attached (unknown emails)
                        CommitSpec::new(SHA1)
                            .author(None, "Alicia", "alice@example.com")
                            .committer(None, "GitHub", "noreply@github.com")
                            .json(),
                        // committer differs from the DB actor id
                        CommitSpec::new(SHA2)
                            .author(Some((12, "bob")), "Bob B", "bob@example.com")
                            .committer(Some((99, "bob")), "Bob B", "bob@example.com")
                            .json(),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Author name mismatch API: Alicia, DB: Alice A, SHA: 1111111111111111111111111111111111111111");
        s.expect_line(0, "DB Committer ID: 12 != API Committer ID: 99, sha: 2222222222222222222222222222222222222222, login: bob");
        assert_eq!(
            s.query(&format!("select author_name, committer_name, committer_email, coalesce(author_id::text, '-'), coalesce(committer_id::text, '-') from gha_commits where sha in ('{SHA1}', '{SHA2}') order by sha")),
            vec![
                vec!["Alicia".to_string(), "GitHub".to_string(), "noreply@github.com".to_string(), "-".to_string(), "-".to_string()],
                vec!["Bob B".to_string(), "Bob B".to_string(), "bob@example.com".to_string(), "12".to_string(), "99".to_string()],
            ]
        );
        // actor 99 (bob) inserted; no identity rows for the placeholder actor 0
        // (bug 66: the e-mails/names of commits GitHub attached no user to used
        // to pile up under actor id 0), bob's e-mail/name once under the author id
        assert_eq!(
            s.query("select login, name from gha_actors where id = 99"),
            vec![vec!["bob".to_string(), "Bob B".to_string()]]
        );
        assert_eq!(
            s.query("select actor_id::text, email from gha_actors_emails order by 1, 2"),
            vec![vec!["12".to_string(), "bob@example.com".to_string()]]
        );
        assert_eq!(
            s.query("select actor_id::text, name from gha_actors_names order by 1, 2"),
            vec![vec!["12".to_string(), "Bob B".to_string()]]
        );
    });
}

/// `GET /repos/{owner}/{repo}/commits/{sha}` of the by-SHA enrichment.
fn commit_path(repo: &str, sha: &str) -> String {
    format!("/repos/{repo}/commits/{sha}")
}

#[test]
fn commits_by_sha_enriches_the_idless_commits() {
    // P3-B: the listing covers the default branch inside the autofetch window
    // only, so the recent gha_commits rows still without an author/committer
    // GitHub id (other branches, dates before the window - the get_repos
    // restored commits) are fetched one by one by SHA after it: SHA3 is
    // enriched by the listing, SHA2 (bob, committed through the web UI) and
    // SHA1 (no GitHub users attached - stays id-less, no actor-0 identity rows)
    // by SHA.
    let sides = check(
        Case::new("cm_bysha", Pass::Commits)
            .env("GHA2DB_DEBUG", "1")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(
                    &commits_path(REPO),
                    &json!([CommitSpec::new(SHA3)
                        .author(Some((13, "carol")), "Carol C", "carol@example.com")
                        .committer(Some((11, "alice")), "Alice A", "alice@example.com")
                        .date("2020-03-01T12:00:00Z")
                        .json()]),
                );
                gh.get_ok(
                    &commit_path(REPO, SHA2),
                    &CommitSpec::new(SHA2)
                        .author(Some((12, "bob")), "Bob B", "bob@example.com")
                        .committer(Some((19864447, "web-flow")), "GitHub", "noreply@github.com")
                        .date("2020-03-01T11:00:00Z")
                        .json(),
                );
                gh.get_ok(
                    &commit_path(REPO, SHA1),
                    &CommitSpec::new(SHA1)
                        .author(None, "Alice A", "alice@example.com")
                        .committer(None, "Alice A", "alice@example.com")
                        .json(),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo: processing 1 commits, page 1");
        s.expect_line(
            0,
            "org/repo: 2 recent commits without author/committer id, fetching by SHA",
        );
        s.expect_line(0, "GH Commits API calls: 1");
        s.expect_line(
            0,
            "GH Commits by SHA API calls: 2, id-less commits: 2, with author: 1, with committer: 1",
        );
        s.expect_no_prefix(0, "Warning: commit not found");
        assert_eq!(
            s.query("select sha, coalesce(author_id::text, '-'), coalesce(committer_id::text, '-'), coalesce(dup_author_login, '-'), coalesce(dup_committer_login, '-'), committer_name, committer_email from gha_commits order by sha"),
            vec![
                vec![SHA1.to_string(), "-".to_string(), "-".to_string(), "".to_string(), "".to_string(), "Alice A".to_string(), "alice@example.com".to_string()],
                vec![SHA2.to_string(), "12".to_string(), "19864447".to_string(), "bob".to_string(), "web-flow".to_string(), "GitHub".to_string(), "noreply@github.com".to_string()],
                vec![SHA3.to_string(), "13".to_string(), "11".to_string(), "carol".to_string(), "alice".to_string(), "Alice A".to_string(), "alice@example.com".to_string()],
            ]
        );
        // web-flow (unknown to gha_actors) inserted, nothing under actor 0
        assert_eq!(
            s.query("select login, name from gha_actors where id = 19864447"),
            vec![vec!["web-flow".to_string(), "GitHub".to_string()]]
        );
        assert_eq!(
            s.query("select actor_id::text, email from gha_actors_emails order by 1, 2"),
            vec![
                vec!["11".to_string(), "alice@example.com".to_string()],
                vec!["12".to_string(), "bob@example.com".to_string()],
                vec!["13".to_string(), "carol@example.com".to_string()],
                vec!["19864447".to_string(), "noreply@github.com".to_string()],
            ]
        );
        assert_eq!(
            s.query("select actor_id::text, name from gha_actors_names order by 1, 2"),
            vec![
                vec!["11".to_string(), "Alice A".to_string()],
                vec!["12".to_string(), "Bob B".to_string()],
                vec!["13".to_string(), "Carol C".to_string()],
                vec!["19864447".to_string(), "GitHub".to_string()],
            ]
        );
        // one request per id-less commit, the files list cut to one entry
        let by_sha: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| r.contains("/commits/"))
            .collect();
        assert_eq!(
            by_sha,
            vec![
                format!(
                    "GET {}?per_page=1 accept={V3_ACCEPT} auth=tok1",
                    commit_path(REPO, SHA1)
                ),
                format!(
                    "GET {}?per_page=1 accept={V3_ACCEPT} auth=tok1",
                    commit_path(REPO, SHA2)
                ),
            ]
        );
    });
}

#[test]
fn commits_by_sha_picks_the_token_per_request() {
    // Bug 65 applies to the by-SHA fetches too: the listing took tok1 (no
    // token seen yet), so the by-SHA fetch starts with the unseen tok2, which
    // answers "rate limit exceeded" (while `GET /rate_limit` still shows it
    // full) - the request is repeated with tok1 at once, nothing is skipped.
    let seed = seed_commit(
        SHA1,
        1000,
        "Alice A",
        "alice@example.com",
        "2020-03-01T10:00:00Z",
    );
    let sides = check(
        Case::new("cm_bysha_tok", Pass::Commits)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .oauth(Some("tok1,tok2"))
            .seed(&seed)
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([]));
                gh.get(
                    &commit_path(REPO, SHA1),
                    vec![
                        Scripted::rate_limited(5000, 3600),
                        Scripted::ok(&CommitSpec::new(SHA1).json()),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "token 1 exhausted until <now> (1 tokens left)");
        s.expect_line(
            0,
            "GH Commits by SHA API calls: 1, id-less commits: 1, with author: 1, with committer: 1",
        );
        assert!(
            !s.lines(0).iter().any(|l| l.contains("rate limited")),
            "{:#?}",
            s.lines(0)
        );
        let by_sha: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| r.contains("/commits/"))
            .collect();
        // (`requests()` is sorted, the chronology is the `token 1 exhausted` line)
        assert_eq!(
            by_sha,
            vec![
                format!(
                    "GET {}?per_page=1 accept={V3_ACCEPT} auth=tok1",
                    commit_path(REPO, SHA1)
                ),
                format!(
                    "GET {}?per_page=1 accept={V3_ACCEPT} auth=tok2",
                    commit_path(REPO, SHA1)
                ),
            ]
        );
        assert_eq!(
            s.column(&format!(
                "select author_id::text from gha_commits where sha = '{SHA1}'"
            )),
            vec!["11".to_string()]
        );
    });
    // With every token exhausted (here: the only one) the commit is skipped
    // like a restore page, the rest of the run is not affected.
    let sides = check(
        Case::new("cm_bysha_rl", Pass::Commits)
            .seed(&seed)
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([]));
                gh.get(
                    &commit_path(REPO, SHA1),
                    vec![Scripted::rate_limited(5000, 3600)],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("org/repo: commit {SHA1}: rate limited, reset in <dur>, skipping"),
        );
        s.expect_line(
            0,
            "GH Commits by SHA API calls: 1, id-less commits: 1, with author: 0, with committer: 0",
        );
        assert_eq!(
            s.column(&format!(
                "select coalesce(author_id::text, '-') from gha_commits where sha = '{SHA1}'"
            )),
            vec!["-".to_string()]
        );
    });
}

#[test]
fn commits_by_sha_caps_a_repository_at_a_thousand() {
    // A repository with more than 1000 id-less recent commits (a project just
    // added, a mass import) gets the newest 1000 per run - the rest waits for
    // the next one - and says so; unknown commits (404) are warned about.
    let mut seed = String::new();
    for i in 0..1001 {
        seed.push_str(&seed_commit(
            &format!("{i:040x}"),
            1000,
            "Alice A",
            "alice@example.com",
            "2020-03-01T10:00:00Z",
        ));
    }
    let sides = check(
        Case::new("cm_bysha_cap", Pass::Commits)
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed)
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo: more than 1000 recent commits without author/committer id, fetching the newest 1000 by SHA",
        );
        s.expect_line(
            0,
            "GH Commits by SHA API calls: 1000, id-less commits: 1000, with author: 0, with committer: 0",
        );
        assert_eq!(
            s.lines(0)
                .iter()
                .filter(|l| l.starts_with("Warning: commit not found: org/repo "))
                .count(),
            1000
        );
        // the same commit date for all: the sha order decides which one waits
        s.expect_line(
            0,
            &format!("Warning: commit not found: org/repo {:040x}", 0),
        );
        s.expect_no_prefix(
            0,
            &format!("Warning: commit not found: org/repo {:040x}", 1000),
        );
    });
}

#[test]
fn commits_shared_affiliations_db() {
    let sides = check(
        Case::new("cm_affs", Pass::Commits)
            .affs_db()
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([CommitSpec::new(SHA1).json()]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Commits API calls: 1");
        assert_eq!(s.count("select count(*) from gha_actors_emails"), 0);
        assert_eq!(s.count("select count(*) from gha_actors_names"), 0);
        assert_eq!(
            s.affs_query("select actor_id, email from gha_actors_emails"),
            vec![vec!["11".to_string(), "alice@example.com".to_string()]]
        );
        assert_eq!(
            s.affs_query("select actor_id, name from gha_actors_names"),
            vec![vec!["11".to_string(), "Alice A".to_string()]]
        );
        // the commit itself is enriched in the project database
        assert_eq!(s.count(&format!("select count(*) from gha_commits where sha = '{SHA1}' and committer_email = 'alice@example.com'")), 1);
    });
}

const SHA4: &str = "4444444444444444444444444444444444444444";

fn unknown_commit_json() -> Value {
    // a commit the GHA archives never delivered (not in gha_commits): both users are unknown
    CommitSpec::new(SHA4)
        .author(Some((14, "dave")), "Dave D", "dave@example.com")
        .committer(Some((15, "erin")), "Erin E", "erin@example.com")
        .date("2020-03-01T11:30:00Z")
        .json()
}

// Go bug 60: author/committer emails and names of every API commit were recorded, but the
// actor row was only inserted for commits already present in gha_commits - the identity rows
// of a commit not delivered by GHA referenced a missing actor (unusable, flagged by the health
// check as dangling); now the actors are ensured whenever their emails/names are recorded
#[test]
fn commits_unknown_sha_ensures_actors() {
    let sides = check(
        Case::new("cm_unknown", Pass::Commits)
            .env("GHA2DB_DEBUG", "2")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(
                    &commits_path(REPO),
                    &json!([unknown_commit_json(), CommitSpec::new(SHA1).json()]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "DB Committer ID: -5608866784325272487 != API Committer ID: 15, sha: 4444444444444444444444444444444444444444, login: erin");
        s.expect_line(0, "DB Author ID: -8839355063028867649 != API Author ID: 14, SHA: 4444444444444444444444444444444444444444, login: dave");
        s.expect_line(0, "SHA 4444444444444444444444444444444444444444 not found");
        // the unknown commit itself is not created
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_commits where sha = '{SHA4}'"
            )),
            0
        );
        assert_eq!(
            s.query("select id, login, name from gha_actors where id in (14, 15) order by id"),
            vec![
                vec!["14".to_string(), "dave".to_string(), "Dave D".to_string()],
                vec!["15".to_string(), "erin".to_string(), "Erin E".to_string()],
            ]
        );
        assert_eq!(
            s.query("select actor_id, email, origin from gha_actors_emails where actor_id in (14, 15) order by 1"),
            vec![
                vec!["14".to_string(), "dave@example.com".to_string(), "1".to_string()],
                vec!["15".to_string(), "erin@example.com".to_string(), "1".to_string()],
            ]
        );
        assert_eq!(
            s.query("select actor_id, name, origin from gha_actors_names where actor_id in (14, 15) order by 1"),
            vec![
                vec!["14".to_string(), "Dave D".to_string(), "1".to_string()],
                vec!["15".to_string(), "Erin E".to_string(), "1".to_string()],
            ]
        );
        // no identity row references a missing actor
        assert_eq!(s.count("select count(*) from gha_actors_emails e where not exists (select 1 from gha_actors a where a.id = e.actor_id)"), 0);
        assert_eq!(s.count("select count(*) from gha_actors_names n where not exists (select 1 from gha_actors a where a.id = n.actor_id)"), 0);
    });
}

#[test]
fn commits_unknown_sha_ensures_actors_in_shared_affiliations_db() {
    let sides = check(
        Case::new("cm_unknown_affs", Pass::Commits)
            .affs_db()
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([unknown_commit_json()]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "GH Commits API calls: 1");
        // everything goes to the shared affiliations database, nothing to the project one
        assert_eq!(
            s.count("select count(*) from gha_actors where id in (14, 15)"),
            0
        );
        assert_eq!(s.count("select count(*) from gha_actors_emails"), 0);
        assert_eq!(
            s.affs_query("select id, login, name from gha_actors where id in (14, 15) order by id"),
            vec![
                vec!["14".to_string(), "dave".to_string(), "Dave D".to_string()],
                vec!["15".to_string(), "erin".to_string(), "Erin E".to_string()],
            ]
        );
        assert_eq!(
            s.affs_query("select actor_id, email from gha_actors_emails order by 1"),
            vec![
                vec!["14".to_string(), "dave@example.com".to_string()],
                vec!["15".to_string(), "erin@example.com".to_string()],
            ]
        );
        assert_eq!(
            s.affs_query("select count(*)::text from gha_actors_emails e where not exists (select 1 from gha_actors a where a.id = e.actor_id)"),
            vec![vec!["0".to_string()]]
        );
    });
}

#[test]
fn commits_hidden_actors() {
    let sides = check(
        Case::new("cm_hide", Pass::Commits)
            .hide(&format!("sha1\n{ALICE_SHA1}\n"))
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get_ok(&commits_path(REPO), &json!([CommitSpec::new(SHA1).json()]));
            }),
    );
    both(&sides, |s| {
        // only the login `alice` is listed: names/emails hash differently and stay
        assert_eq!(
            s.query(&format!("select author_name, author_email, dup_author_login, dup_committer_login from gha_commits where sha = '{SHA1}'")),
            vec![vec![
                "Alice A".to_string(),
                "alice@example.com".to_string(),
                format!("anon-{ALICE_SHA1}"),
                format!("anon-{ALICE_SHA1}"),
            ]]
        );
        assert_eq!(
            s.column("select email from gha_actors_emails"),
            vec!["alice@example.com".to_string()]
        );
    });
}

#[test]
fn commits_paging_and_progress() {
    let base = format!(
        "{}?per_page=100&since=2020-03-01T10%3A58%3A00Z&until=2020-03-01T12%3A02%3A00Z",
        commits_path(REPO)
    );
    let sides = check(
        Case::new("cm_paging", Pass::Commits)
            .env("GHA2DB_DEBUG", "1")
            .seed(&commits_seed())
            .setup(move |gh| {
                gh.get(
                    &format!("{}?per_page=100", commits_path(REPO)),
                    vec![Scripted::ok(&json!([CommitSpec::new(SHA3).json()])).paged(&base, 1, 2)],
                );
                gh.get(
                    &format!("{}?page=2&per_page=100", commits_path(REPO)),
                    vec![Scripted::ok(&json!([CommitSpec::new(SHA2).json()])).paged(&base, 2, 2)],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo: processing 1 commits, page 1");
        s.expect_line(0, "org/repo: processing 1 commits, page 2");
        s.expect_line(0, "GH Commits API calls: 2");
        assert!(
            s.requests()
                .iter()
                .any(|r| r.contains("page=2&per_page=100&since=")),
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn commits_error_paths() {
    let sides = check(
        Case::new("cm_404", Pass::Commits)
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get(&commits_path(REPO), vec![Scripted::not_found()]);
            }),
    );
    both(&sides, |s| {
        s.expect_prefix(0, "Not found (Repositories.ListCommits) for org/repo: ");
        s.expect_line(0, "Warning: not found: org/repo");
        s.expect_line(0, "GH Commits API calls: 1");
    });
    let sides = check(
        Case::new("cm_abuse", Pass::Commits)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get(
                    &commits_path(REPO),
                    vec![
                        Scripted::abuse(Some(1)),
                        Scripted::ok(&json!([CommitSpec::new(SHA1).json()])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Abuse detected (Repositories.ListCommits) for org/repo");
        s.expect_line(0, "GitHub API abuse detected (issues events), wait <dur>");
        s.expect_line(
            0,
            "Repo commits Try: 1, rem: [4999], waitPeriod: [<dur>], hint: 0",
        );
        s.expect_line(0, "GH Commits API calls: 2");
    });
    let sides = check(
        Case::new("cm_502", Pass::Commits)
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get(
                    &commits_path(REPO),
                    vec![Scripted::error(502, "Server Error")],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "Error: GetRateLimit call failed 2 times while getting events, aborting",
        );
        s.expect_line(0, "GH Commits API calls: 2");
        s.expect_line(0, &lost_calls(1, "org/repo commits"));
        assert_eq!(s.code(0), Some(3));
    });
    let sides = check(
        Case::new("cm_limit", Pass::Commits)
            .seed(&commits_seed())
            .setup(|gh| {
                gh.set_default_rate(5000, 0, 3600);
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Error: API limit reached while getting commits data, aborting, don't want to wait <dur>");
        s.expect_line(0, "GH Commits API calls: 0");
    });
}

#[test]
fn commits_multi_threaded() {
    let mut case = Case::new("cm_mt", Pass::Commits).mt();
    for i in 0..10 {
        let repo = format!("org/r{i}");
        case = case.seed(&seed_event(
            2000 + i,
            "PushEvent",
            &repo,
            600 + i,
            (11, "alice"),
            "2020-02-02T10:00:00Z",
        ));
        case = case.seed(&format!(
            "insert into gha_commits(sha, event_id, author_name, message, is_distinct, dup_actor_id, dup_actor_login, \
             dup_repo_id, dup_repo_name, dup_type, dup_created_at, author_email) values('{i}{i}{i}', {}, 'X', 'm', true, 11, \
             'alice', {}, '{repo}', 'PushEvent', '2020-03-01 10:00:00', 'x@example.com');",
            2000 + i,
            600 + i
        ));
    }
    let sides = check(case.seed(&commits_seed()).setup(|gh| {
        gh.get_ok(&commits_path(REPO), &json!([CommitSpec::new(SHA1).json()]));
        for i in 0..10 {
            gh.get_ok(
                &commits_path(&format!("org/r{i}")),
                &json!([CommitSpec::new(&format!("{i}{i}{i}"))
                    .author(Some((12, "bob")), "Bob B", "bob@example.com")
                    .json()]),
            );
        }
    }));
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 11 repos - GHAPI commits part");
        s.expect_line(0, "GH Commits API calls: 11");
        assert_eq!(
            s.count("select count(*) from gha_commits where author_id = 12"),
            10
        );
    });
}

// ---------------------------------------------------------------------------
// Scenarios: API restores (comments, reviews, forks, releases, stars)
// ---------------------------------------------------------------------------

const ARTIFICIAL_BASE: i64 = 281474976710656;
const COMMENT_BASE: i64 = ARTIFICIAL_BASE + 4_000_000_000_000;
const REVIEW_COMMENT_BASE: i64 = ARTIFICIAL_BASE + 8_000_000_000_000;
const COMMIT_COMMENT_BASE: i64 = ARTIFICIAL_BASE + 12_000_000_000_000;
const REVIEW_BASE: i64 = ARTIFICIAL_BASE + 16_000_000_000_000;
const FORK_BASE: i64 = ARTIFICIAL_BASE + 20_000_000_000_000;
const RELEASE_BASE: i64 = ARTIFICIAL_BASE + 24_000_000_000_000;

fn issue_comments_path(repo: &str) -> String {
    format!("/repos/{repo}/issues/comments")
}
fn review_comments_path(repo: &str) -> String {
    format!("/repos/{repo}/pulls/comments")
}
fn commit_comments_path(repo: &str) -> String {
    format!("/repos/{repo}/comments")
}

/// Issue #1 and PR #2 rows, so the restored payloads can reference them.
fn issue_and_pr_seed() -> String {
    let mut s = seed_issue_row(7001, 1000, 1, false);
    s.push_str(&seed_pr_row(7102, 1000, 2));
    s
}

/// A pre-existing restored/archived comment row of the given kind.
fn seed_comment(id: i64, event_id: i64, e_type: &str) -> String {
    format!(
        "insert into gha_comments(id, event_id, body, created_at, updated_at, user_id, dup_actor_id, dup_actor_login, \
         dup_repo_id, dup_repo_name, dup_type, dup_created_at, dup_user_login) values({id}, {event_id}, 'old', \
         '2020-05-01 09:00:00', '2020-05-01 09:00:00', 12, 12, 'bob', {REPO_ID}, {}, {}, '2020-05-01 09:00:00', 'bob');",
        sql_str(REPO),
        sql_str(e_type)
    )
}

/// Empty `[]` answers for every restore endpoint of `repo` (the commit
/// comments probe included).
fn empty_restores(gh: &FakeGitHub, repo: &str) {
    gh.get_ok(&issue_comments_path(repo), &json!([]));
    gh.get_ok(&review_comments_path(repo), &json!([]));
    gh.get_ok(&commit_comments_path(repo), &json!([]));
    gh.get_ok(&format!("/repos/{repo}/pulls"), &json!([]));
    gh.get_ok(&format!("/repos/{repo}/forks"), &json!([]));
    gh.get_ok(&format!("/repos/{repo}/releases"), &json!([]));
}

#[test]
fn comments_restore_all_three_kinds() {
    let sides = check(
        Case::new("rc_all", Pass::Comments)
            .seed(&issue_and_pr_seed())
            .seed(&seed_comment(
                90002,
                COMMENT_BASE + 90002,
                "IssueCommentEvent",
            ))
            .setup(|gh| {
                let mut no_user = issue_comment_json(
                    90003,
                    1,
                    (14, "dave"),
                    "2020-05-01T12:00:00Z",
                    None,
                    "No user",
                );
                no_user["user"] = Value::Null;
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([
                        issue_comment_json(
                            90001,
                            1,
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some("2020-05-01T10:30:00Z"),
                            "First!"
                        ),
                        issue_comment_json(
                            90002,
                            1,
                            (12, "bob"),
                            "2020-05-01T11:00:00Z",
                            None,
                            "Already there"
                        ),
                        no_user,
                        issue_comment_json(
                            90004,
                            77,
                            (14, "dave"),
                            "2020-05-01T13:00:00Z",
                            None,
                            "Unknown issue"
                        ),
                    ]),
                );
                gh.get_ok(
                    &review_comments_path(REPO),
                    &json!([review_comment_json(
                        91001,
                        2,
                        (12, "bob"),
                        "2020-05-02T10:00:00Z",
                        "Nit",
                        Some(95001)
                    )]),
                );
                gh.get_ok(
                    &commit_comments_path(REPO),
                    &json!([
                        commit_comment_json(92001, (11, "alice"), OLD, "Ancient"),
                        commit_comment_json(92002, (11, "alice"), "2020-05-03T10:00:00Z", "LGTM"),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processing 1 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "RestoreIssueComment: org/repo: skipping comment with missing id/user/created_at",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 6, restored 4",
        );
        s.expect_line(
            0,
            "targeted postprocess skipped: gha_texts is empty, full structure rebuild pending",
        );
        assert_eq!(
            s.query("select id, event_id, body, created_at, updated_at, user_id, dup_type, dup_actor_login, coalesce(commit_id, '-'), coalesce(position::text, '-'), coalesce(path, '-'), coalesce(pull_request_review_id::text, '-') from gha_comments order by id"),
            vec![
                vec!["90001".to_string(), (COMMENT_BASE + 90001).to_string(), "First!".to_string(), "2020-05-01T10:00:00Z".to_string(), "2020-05-01T10:30:00Z".to_string(), "11".to_string(), "IssueCommentEvent".to_string(), "alice".to_string(), "-".to_string(), "-".to_string(), "-".to_string(), "-".to_string()],
                vec!["90002".to_string(), (COMMENT_BASE + 90002).to_string(), "old".to_string(), "2020-05-01T09:00:00Z".to_string(), "2020-05-01T09:00:00Z".to_string(), "12".to_string(), "IssueCommentEvent".to_string(), "bob".to_string(), "-".to_string(), "-".to_string(), "-".to_string(), "-".to_string()],
                vec!["90004".to_string(), (COMMENT_BASE + 90004).to_string(), "Unknown issue".to_string(), "2020-05-01T13:00:00Z".to_string(), "2020-05-01T13:00:00Z".to_string(), "14".to_string(), "IssueCommentEvent".to_string(), "dave".to_string(), "-".to_string(), "-".to_string(), "-".to_string(), "-".to_string()],
                vec!["91001".to_string(), (REVIEW_COMMENT_BASE + 91001).to_string(), "Nit".to_string(), "2020-05-02T10:00:00Z".to_string(), "2020-05-02T10:00:00Z".to_string(), "12".to_string(), "PullRequestReviewCommentEvent".to_string(), "bob".to_string(), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(), "4".to_string(), "src/main.go".to_string(), "95001".to_string()],
                vec!["92002".to_string(), (COMMIT_COMMENT_BASE + 92002).to_string(), "LGTM".to_string(), "2020-05-03T10:00:00Z".to_string(), "2020-05-03T10:00:00Z".to_string(), "11".to_string(), "CommitCommentEvent".to_string(), "alice".to_string(), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(), "7".to_string(), "README.md".to_string(), "-".to_string()],
            ]
        );
        assert_eq!(
            s.query("select id, type, actor_id, repo_id, org_id, created_at, dup_actor_login, dup_repo_name from gha_events where id > 1000 order by id"),
            vec![
                vec![(COMMENT_BASE + 90001).to_string(), "IssueCommentEvent".to_string(), "11".to_string(), "500".to_string(), "1".to_string(), "2020-05-01T10:00:00Z".to_string(), "alice".to_string(), REPO.to_string()],
                vec![(COMMENT_BASE + 90004).to_string(), "IssueCommentEvent".to_string(), "14".to_string(), "500".to_string(), "1".to_string(), "2020-05-01T13:00:00Z".to_string(), "dave".to_string(), REPO.to_string()],
                vec![(REVIEW_COMMENT_BASE + 91001).to_string(), "PullRequestReviewCommentEvent".to_string(), "12".to_string(), "500".to_string(), "1".to_string(), "2020-05-02T10:00:00Z".to_string(), "bob".to_string(), REPO.to_string()],
                vec![(COMMIT_COMMENT_BASE + 92002).to_string(), "CommitCommentEvent".to_string(), "11".to_string(), "500".to_string(), "1".to_string(), "2020-05-03T10:00:00Z".to_string(), "alice".to_string(), REPO.to_string()],
            ]
        );
        assert_eq!(
            s.query("select event_id, action, coalesce(number::text, '-'), coalesce(issue_id::text, '-'), coalesce(pull_request_id::text, '-'), comment_id, coalesce(commit, '-'), dup_type from gha_payloads order by event_id"),
            vec![
                vec![(COMMENT_BASE + 90001).to_string(), "created".to_string(), "1".to_string(), "7001".to_string(), "-".to_string(), "90001".to_string(), "-".to_string(), "IssueCommentEvent".to_string()],
                vec![(COMMENT_BASE + 90004).to_string(), "created".to_string(), "77".to_string(), "-".to_string(), "-".to_string(), "90004".to_string(), "-".to_string(), "IssueCommentEvent".to_string()],
                vec![(REVIEW_COMMENT_BASE + 91001).to_string(), "created".to_string(), "2".to_string(), "-".to_string(), "7102".to_string(), "91001".to_string(), "-".to_string(), "PullRequestReviewCommentEvent".to_string()],
                vec![(COMMIT_COMMENT_BASE + 92002).to_string(), "created".to_string(), "-".to_string(), "-".to_string(), "-".to_string(), "92002".to_string(), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(), "CommitCommentEvent".to_string()],
            ]
        );
        // dave was unknown: added by ghActor
        assert_eq!(
            s.query("select login from gha_actors where id = 14"),
            vec![vec!["dave".to_string()]]
        );
        let reqs = s.requests();
        assert!(reqs.iter().any(|r| r.starts_with(&format!("GET {}?direction=asc&page=1&per_page=100&since=<recent>&sort=updated accept={SQUIRREL_ACCEPT} auth=tok1", issue_comments_path(REPO)))), "{reqs:#?}");
        assert!(reqs.iter().any(|r| r.starts_with(&format!("GET {}?direction=asc&page=1&per_page=100&since=<recent>&sort=updated accept={REVIEW_COMMENTS_ACCEPT} auth=tok1", review_comments_path(REPO)))), "{reqs:#?}");
        // the commit comments page 1 is fetched twice: the last-page probe and the walk
        assert_eq!(
            reqs.iter()
                .filter(|r| r.starts_with(&format!(
                    "GET {}?page=1&per_page=100 accept={SQUIRREL_ACCEPT}",
                    commit_comments_path(REPO)
                )))
                .count(),
            2,
            "{reqs:#?}"
        );
    });
}

#[test]
fn comments_restore_runs_the_targeted_postprocess() {
    let sides = check(
        Case::new("rc_pp", Pass::Comments)
            .util_sql()
            .seed(&issue_and_pr_seed())
            .seed("insert into gha_texts(event_id, body, created_at, repo_id, repo_name, actor_id, actor_login, type) values(1000, 'seed', '2020-02-01 10:00:00', 500, 'org/repo', 11, 'alice', 'IssuesEvent');")
            .setup(|gh| {
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([
                        issue_comment_json(90001, 1, (11, "alice"), "2020-05-01T10:00:00Z", None, "First!"),
                        issue_comment_json(90005, 1, (11, "alice"), "2020-05-01T10:05:00Z", None, ""),
                    ]),
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 2, restored 2",
        );
        s.expect_line(
            0,
            "targeted postprocess executed for 2 restored event id(s)",
        );
        // the non-empty body made it into gha_texts (plus the seed row)
        assert_eq!(
            s.query("select event_id, body, type from gha_texts order by event_id"),
            vec![
                vec![
                    "1000".to_string(),
                    "seed".to_string(),
                    "IssuesEvent".to_string()
                ],
                vec![
                    (COMMENT_BASE + 90001).to_string(),
                    "First!".to_string(),
                    "IssueCommentEvent".to_string()
                ],
            ]
        );
    });
}

#[test]
fn comments_restore_reuses_raw_events() {
    let sides = check(
        Case::new("rc_raw", Pass::Comments)
            .seed(&issue_and_pr_seed())
            // a raw archived event for comment 90001 (verified via its payload)
            .seed(&seed_event(1500, "IssueCommentEvent", REPO, REPO_ID, (11, "alice"), "2020-05-01T10:00:00Z"))
            .seed("insert into gha_payloads(event_id, comment_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at) values(1500, 90001, 'alice', 500, 'org/repo', 'IssueCommentEvent', '2020-05-01 10:00:00');")
            // two candidates without payload values for comment 90006: cannot verify
            .seed(&seed_event(1501, "IssueCommentEvent", REPO, REPO_ID, (12, "bob"), "2020-05-01T11:00:00Z"))
            .seed(&seed_event(1502, "IssueCommentEvent", REPO, REPO_ID, (12, "bob"), "2020-05-01T11:00:00Z"))
            // one candidate with a different payload comment id for 90007: not reused
            .seed(&seed_event(1503, "IssueCommentEvent", REPO, REPO_ID, (11, "alice"), "2020-05-01T12:00:00Z"))
            .seed("insert into gha_payloads(event_id, comment_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at) values(1503, 1, 'alice', 500, 'org/repo', 'IssueCommentEvent', '2020-05-01 12:00:00');")
            .setup(|gh| {
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([
                        issue_comment_json(90001, 1, (11, "alice"), "2020-05-01T10:00:00Z", None, "First!"),
                        issue_comment_json(90006, 1, (12, "bob"), "2020-05-01T11:00:00Z", None, "Second"),
                        issue_comment_json(90007, 1, (11, "alice"), "2020-05-01T12:00:00Z", None, "Third"),
                    ]),
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "findRawEventID: cannot verify raw event for (IssueCommentEvent, org/repo, 12, 2020-05-01 11:00:00 +0000 UTC, comment_id=90006), creating artificial event");
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 3, restored 3",
        );
        assert_eq!(
            s.query("select id, event_id from gha_comments order by id"),
            vec![
                vec!["90001".to_string(), "1500".to_string()],
                vec!["90006".to_string(), (COMMENT_BASE + 90006).to_string()],
                vec!["90007".to_string(), (COMMENT_BASE + 90007).to_string()],
            ]
        );
        // the reused event's payload is enriched (coalesce), not duplicated
        assert_eq!(
            s.query("select event_id, coalesce(number::text, '-'), coalesce(issue_id::text, '-'), comment_id from gha_payloads where event_id = 1500"),
            vec![vec!["1500".to_string(), "1".to_string(), "7001".to_string(), "90001".to_string()]]
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id = 1500"),
            1
        );
    });
}

#[test]
fn comments_restore_walks_commit_comment_pages_backwards() {
    let base = format!("{}?per_page=100", commit_comments_path(REPO));
    let sides = check(Case::new("rc_walk", Pass::Comments).setup(move |gh| {
        gh.get_ok(&issue_comments_path(REPO), &json!([]));
        gh.get_ok(&review_comments_path(REPO), &json!([]));
        gh.get(
            &format!("{}?page=1", commit_comments_path(REPO)),
            vec![Scripted::ok(&json!([commit_comment_json(
                92001,
                (11, "alice"),
                OLD,
                "Ancient"
            )]))
            .paged(&base, 1, 3)],
        );
        gh.get(
            &format!("{}?page=2", commit_comments_path(REPO)),
            vec![Scripted::ok(&json!([
                commit_comment_json(92002, (11, "alice"), OLD, "Old"),
                commit_comment_json(92003, (12, "bob"), "2020-05-01T10:00:00Z", "Recent enough"),
            ]))
            .paged(&base, 2, 3)],
        );
        gh.get(
            &format!("{}?page=3", commit_comments_path(REPO)),
            vec![Scripted::ok(&json!([
                commit_comment_json(92004, (12, "bob"), "2020-05-02T10:00:00Z", "New"),
                commit_comment_json(92005, (12, "bob"), "2020-05-03T10:00:00Z", "Newer"),
            ]))
            .paged(&base, 3, 3)],
        );
    }));
    both(&sides, |s| {
        // pages: issue 1 + review 1 + commit comments 3, 2, 1 (page 1 has nothing recent → stop)
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 5 pages, checked 3, restored 3",
        );
        let reqs = s.requests();
        let commit_pages: Vec<&String> = reqs
            .iter()
            .filter(|r| r.contains("/repos/org/repo/comments?"))
            .collect();
        // probe page 1, then 3, 2, 1
        assert_eq!(commit_pages.len(), 4, "{commit_pages:#?}");
        assert_eq!(
            s.column("select id::text from gha_comments order by id"),
            vec![
                "92003".to_string(),
                "92004".to_string(),
                "92005".to_string()
            ]
        );
    });
}

#[test]
fn comments_restore_pages_and_stops_without_next() {
    let sides = check(
        Case::new("rc_pages", Pass::Comments)
            .seed(&issue_and_pr_seed())
            .setup(|gh| {
                let base = format!(
                    "{}?direction=asc&per_page=100&sort=updated",
                    issue_comments_path(REPO)
                );
                gh.get(
                    &format!("{}?page=1", issue_comments_path(REPO)),
                    vec![Scripted::ok(&json!([issue_comment_json(
                        90001,
                        1,
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        None,
                        "p1"
                    )]))
                    .paged(&base, 1, 2)],
                );
                gh.get(
                    &format!("{}?page=2", issue_comments_path(REPO)),
                    vec![Scripted::ok(&json!([issue_comment_json(
                        90002,
                        1,
                        (11, "alice"),
                        "2020-05-01T11:00:00Z",
                        None,
                        "p2"
                    )]))
                    .paged(&base, 2, 2)],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 4 pages, checked 2, restored 2",
        );
        assert!(
            s.requests()
                .iter()
                .any(|r| r.contains("/issues/comments?direction=asc&page=2&per_page=100")),
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn restore_skips_repos_without_id_or_malformed_names() {
    let sides = check(
        // Go builds the repo list from a map: per-repo lines come in random
        // order even single-threaded → multiset comparison.
        Case::new("rc_badrepos", Pass::Comments)
            .unordered()
            .seed(&seed_event(
                1001,
                "PushEvent",
                "noslash",
                701,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ))
            .seed(&seed_event(
                1002,
                "PushEvent",
                "org/zero",
                0,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ))
            .setup(|gh| {
                empty_restores(gh, REPO);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processing 3 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "WARNING: ghapi2db comments restore: malformed repo name: 'noslash'",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: org/zero: no existing repo_id, skipping restore",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 3 repos, 3 pages, checked 0, restored 0",
        );
        assert!(!s
            .requests()
            .iter()
            .any(|r| r.contains("org/zero") || r.contains("noslash")));
    });
}

#[test]
fn restore_api_error_paths() {
    let mut case = Case::new("rc_errors", Pass::Comments)
        .unordered()
        .loose("org/gone issue comments: error: ");
    for (i, r) in ["r404", "r410", "r500", "abuse", "abuse2", "gone"]
        .iter()
        .enumerate()
    {
        case = case.seed(&seed_event(
            1100 + i as i64,
            "PushEvent",
            &format!("org/{r}"),
            700 + i as i64,
            (11, "alice"),
            "2020-02-02T10:00:00Z",
        ));
    }
    let sides = check(case.setup(|gh| {
        empty_restores(gh, REPO);
        for r in ["r404", "r410", "r500", "abuse", "abuse2", "gone"] {
            let repo = format!("org/{r}");
            gh.get_ok(&review_comments_path(&repo), &json!([]));
            gh.get_ok(&commit_comments_path(&repo), &json!([]));
        }
        gh.get(
            &issue_comments_path("org/r404"),
            vec![Scripted::not_found()],
        );
        gh.get(
            &issue_comments_path("org/r410"),
            vec![Scripted::error(410, "This issue was deleted")],
        );
        gh.get(
            &issue_comments_path("org/r500"),
            vec![Scripted::error(500, "Internal Server Error")],
        );
        gh.get(
            &issue_comments_path("org/abuse"),
            vec![
                Scripted::abuse(Some(1)),
                Scripted::ok(&json!([issue_comment_json(
                    90001,
                    1,
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    None,
                    "after abuse"
                )])),
            ],
        );
        gh.get(
            &issue_comments_path("org/abuse2"),
            vec![Scripted::abuse(Some(3600))],
        );
        gh.get(&issue_comments_path("org/gone"), vec![Scripted::hangup()]);
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processing 7 repos, recent date: <recent>",
        );
        // a server error and a dropped connection are tried again, then given up and reported
        s.expect_line(0, "org/r500 issue comments: status 500, retry 1/2");
        s.expect_line(0, "org/r500 issue comments: status 500, retry 2/2");
        s.expect_line(0, "org/r500 issue comments: giving up after 2 retries");
        s.expect_line(0, "org/gone issue comments: giving up after 2 retries");
        s.expect_line(
            0,
            &lost_calls(2, "org/gone issue comments; org/r500 issue comments"),
        );
        assert_eq!(s.code(0), Some(3));
        s.expect_line(
            0,
            "org/abuse issue comments: abuse detected, waiting <dur>, retry 1/2",
        );
        s.expect_line(
            0,
            "org/abuse2 issue comments: abuse detected, don't want to wait <dur>, skipping",
        );
        s.expect_prefix(0, "org/gone issue comments: error: ");
        // 404/410 are silent
        s.expect_no_prefix(0, "org/r404 ");
        s.expect_no_prefix(0, "org/r410 ");
        // the retried repo's comment got restored after the abuse wait
        assert_eq!(
            s.column("select dup_repo_name from gha_comments"),
            vec!["org/abuse".to_string()]
        );
        // 7 repos × (review + commit comments pages) + the two issue comments pages that worked
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 7 repos, 16 pages, checked 1, restored 1",
        );
    });
}

#[test]
fn restore_rate_limited_response_skips_the_rest() {
    // once a 403 with X-RateLimit-Remaining: 0 arrives, the (only) token is
    // known to be exhausted until its reset: every later page is "rate
    // limited" without another request - whatever `/rate_limit` would say
    // about the (fake) token's points (bug 65: the token choice follows the
    // answers, not the unreliable `/rate_limit`).
    let sides = check(
        Case::new("rc_rl", Pass::Comments)
            .seed_only(&seed_event(
                1000,
                "PushEvent",
                REPO,
                REPO_ID,
                (11, "alice"),
                "2020-02-01T10:00:00Z",
            ))
            .setup(|gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![Scripted::rate_limited(5000, 3600)],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo issue comments: rate limited, reset in <dur>, skipping",
        );
        s.expect_line(
            0,
            "org/repo review comments: rate limited, reset in <dur>, skipping",
        );
        s.expect_line(
            0,
            "org/repo commit comments last page: rate limited, reset in <dur>, skipping",
        );
        s.expect_line(
            0,
            "org/repo commit comments: rate limited, reset in <dur>, skipping",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 0 pages, checked 0, restored 0",
        );
        // only the first call reached the API
        assert_eq!(
            s.requests()
                .iter()
                .filter(|r| r.contains("/repos/"))
                .count(),
            1,
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn restore_plain_403_gives_up_after_retries() {
    let sides = check(
        Case::new("rc_403", Pass::Comments)
            .env("GHA2DB_MAX_GHAPI_RETRY", "1")
            .setup(|gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![Scripted::error(403, "Forbidden")],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo issue comments: abuse detected, retry 1/1");
        s.expect_line(0, "org/repo issue comments: giving up after 1 retries");
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 2 pages, checked 0, restored 0",
        );
        // a 403 on every try is not a lost call (GitHub does not serve the repository)
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
}

#[test]
fn restore_fatal_errors_when_asked() {
    let sides = check(
        Case::new("rc_fatal", Pass::Comments)
            .env("GHA2DB_GHAPI_ERROR_FATAL", "1")
            .setup(|gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![Scripted::rate_limited(5000, 3600)],
                );
            }),
    );
    both(&sides, |s| {
        assert_ne!(s.code(0), Some(0));
        assert_eq!(s.errors(0).len(), 1, "{:?}", s.errors(0));
        assert!(
            s.errors(0)[0].contains("org/repo issue comments: rate limited, don't want to wait "),
            "{:?}",
            s.errors(0)
        );
    });
}

#[test]
fn restore_skip_pdb_restores_nothing() {
    let sides = check(
        Case::new("rc_skippdb", Pass::Comments)
            .env("GHA2DB_SKIPPDB", "1")
            .setup(|gh| {
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([issue_comment_json(
                        90001,
                        1,
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        None,
                        "First!"
                    )]),
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 1, restored 0",
        );
        assert_eq!(s.count("select count(*) from gha_comments"), 0);
    });
}

#[test]
fn restore_hidden_actors() {
    let sides = check(
        Case::new("rc_hide", Pass::Comments)
            .hide(&format!("sha1\n{ALICE_SHA1}\n"))
            .seed_only(&seed_event(
                1000,
                "IssuesEvent",
                REPO,
                REPO_ID,
                (12, "bob"),
                "2020-02-01T10:00:00Z",
            ))
            .setup(|gh| {
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([issue_comment_json(
                        90001,
                        1,
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        None,
                        "by alice"
                    )]),
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        let anon = format!("anon-{ALICE_SHA1}");
        assert_eq!(
            s.query("select dup_actor_login, dup_user_login from gha_comments"),
            vec![vec![anon.clone(), anon.clone()]]
        );
        assert_eq!(
            s.column("select dup_actor_login from gha_events where id > 1000"),
            vec![anon.clone()]
        );
        assert_eq!(
            s.column("select dup_actor_login from gha_payloads"),
            vec![anon.clone()]
        );
        assert_eq!(
            s.query("select login from gha_actors where id = 11"),
            vec![vec![anon]]
        );
    });
}

#[test]
fn restore_pass_refreshes_the_rate_every_20_repos() {
    let mk = |name: &'static str, reset_in: i64| {
        let mut case = Case::new(name, Pass::Comments);
        for i in 0..19 {
            case = case.seed(&seed_event(
                1100 + i,
                "PushEvent",
                &format!("org/r{i:02}"),
                700 + i,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ));
        }
        case.setup(move |gh| {
            // the pass-start poll is healthy, the refresh after the 20th
            // repository sees the exhausted token (the API calls themselves
            // do not poll - bug 65: the token choice follows the answers)
            gh.get(
                "/rate_limit",
                vec![
                    Scripted::ok(&rate_json(5000, 4000, 3600)),
                    Scripted::ok(&rate_json(5000, 0, reset_in)),
                ],
            );
            empty_restores(gh, REPO);
            for i in 0..19 {
                empty_restores(gh, &format!("org/r{i:02}"));
            }
        })
    };
    let sides = check(mk("rc_rate_abort", 3600));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processing 20 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: API limit reached, don't want to wait <dur>",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 20 repos, 60 pages, checked 0, restored 0",
        );
        // 1 at the pass start + the refresh after the 20th repository + the
        // re-poll after "don't want to wait"
        assert_eq!(
            s.requests()
                .iter()
                .filter(|r| r.starts_with("GET /rate_limit "))
                .count(),
            3
        );
    });
    let sides = check(mk("rc_rate_wait", 1));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: API limit reached, waiting <dur>",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 20 repos, 60 pages, checked 0, restored 0",
        );
    });
}

#[test]
fn restore_multi_threaded() {
    let mut case = Case::new("rc_mt", Pass::Comments).mt();
    for i in 0..10 {
        case = case.seed(&seed_event(
            1100 + i,
            "PushEvent",
            &format!("org/r{i}"),
            700 + i,
            (11, "alice"),
            "2020-02-02T10:00:00Z",
        ));
    }
    let sides = check(case.setup(|gh| {
        empty_restores(gh, REPO);
        for i in 0..10 {
            let repo = format!("org/r{i}");
            gh.get_ok(
                &issue_comments_path(&repo),
                &json!([issue_comment_json(
                    90000 + i,
                    1,
                    (11, "alice"),
                    "2020-05-01T10:00:00Z",
                    None,
                    "hello"
                )]),
            );
            gh.get_ok(&review_comments_path(&repo), &json!([]));
            gh.get_ok(&commit_comments_path(&repo), &json!([]));
        }
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 11 repos, 33 pages, checked 10, restored 10",
        );
        assert_eq!(s.count("select count(*) from gha_comments"), 10);
    });
}

#[test]
fn reviews_restore() {
    let sides = check(
        Case::new("rr_basic", Pass::Reviews)
            .seed(&issue_and_pr_seed())
            .seed("insert into gha_reviews(id, user_id, commit_id, submitted_at, author_association, state, body, event_id, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at, dup_user_login) values(95002, 12, 'bbbb', '2020-05-04 10:00:00', 'MEMBER', 'COMMENTED', 'x', 1000, 12, 'bob', 500, 'org/repo', 'PullRequestReviewEvent', '2020-05-04 10:00:00', 'bob');")
            // two raw candidates for review 95001 → ambiguous
            .seed(&seed_event(1501, "PullRequestReviewEvent", REPO, REPO_ID, (11, "alice"), "2020-05-05T10:00:00Z"))
            .seed(&seed_event(1502, "PullRequestReviewEvent", REPO, REPO_ID, (11, "alice"), "2020-05-05T10:00:00Z"))
            .setup(|gh| {
                let mut pending = review_json(95003, (12, "bob"), "2020-05-04T11:00:00Z", "PENDING", None);
                pending["submitted_at"] = Value::Null;
                gh.get_ok(
                    "/repos/org/repo/pulls",
                    &json!([
                        pr_list_json(2, "2020-05-05T12:00:00Z"),
                        pr_list_json(3, "2020-05-04T12:00:00Z"),
                        pr_list_json(4, OLD),
                        pr_list_json(5, "2020-05-03T12:00:00Z"),
                    ]),
                );
                gh.get_ok(
                    "/repos/org/repo/pulls/2/reviews",
                    &json!([
                        review_json(95001, (11, "alice"), "2020-05-05T10:00:00Z", "APPROVED", Some("Ship it")),
                        review_json(95002, (12, "bob"), "2020-05-04T10:00:00Z", "COMMENTED", Some("x")),
                        pending,
                    ]),
                );
                gh.get_ok(
                    "/repos/org/repo/pulls/3/reviews",
                    &json!([review_json(95004, (14, "dave"), "2020-05-04T09:00:00Z", "CHANGES_REQUESTED", None)]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db reviews restore: processing 1 repos, recent date: <recent>",
        );
        s.expect_line(0, "findRawEventID: ambiguous raw events for (PullRequestReviewEvent, org/repo, 11, 2020-05-05 10:00:00 +0000 UTC), creating artificial event");
        // PR 4 is older than the recent date: the list stops there (PR 5 is never looked at)
        s.expect_line(
            0,
            "ghapi2db reviews restore: processed 1 repos, 3 pages, checked 3, restored 2",
        );
        s.expect_line(
            0,
            "targeted postprocess skipped: gha_texts is empty, full structure rebuild pending",
        );
        assert!(!s.requests().iter().any(|r| r.contains("/pulls/5/")));
        assert!(s.requests().iter().any(|r| r.starts_with("GET /repos/org/repo/pulls?direction=desc&page=1&per_page=100&sort=updated&state=all ")), "{:?}", s.requests());
        assert_eq!(
            s.query("select id, user_id, commit_id, submitted_at, author_association, state, coalesce(body, '-'), event_id, dup_actor_login from gha_reviews order by id"),
            vec![
                vec!["95001".to_string(), "11".to_string(), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(), "2020-05-05T10:00:00Z".to_string(), "COLLABORATOR".to_string(), "APPROVED".to_string(), "Ship it".to_string(), (REVIEW_BASE + 95001).to_string(), "alice".to_string()],
                vec!["95002".to_string(), "12".to_string(), "bbbb".to_string(), "2020-05-04T10:00:00Z".to_string(), "MEMBER".to_string(), "COMMENTED".to_string(), "x".to_string(), "1000".to_string(), "bob".to_string()],
                vec!["95004".to_string(), "14".to_string(), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(), "2020-05-04T09:00:00Z".to_string(), "COLLABORATOR".to_string(), "CHANGES_REQUESTED".to_string(), "-".to_string(), (REVIEW_BASE + 95004).to_string(), "dave".to_string()],
            ]
        );
        assert_eq!(
            s.query("select event_id, action, number, coalesce(pull_request_id::text, '-'), dup_type from gha_payloads order by event_id"),
            vec![
                vec![(REVIEW_BASE + 95001).to_string(), "created".to_string(), "2".to_string(), "7102".to_string(), "PullRequestReviewEvent".to_string()],
                vec![(REVIEW_BASE + 95004).to_string(), "created".to_string(), "3".to_string(), "-".to_string(), "PullRequestReviewEvent".to_string()],
            ]
        );
    });
}

#[test]
fn reviews_restore_paging() {
    let prs_base =
        "/repos/org/repo/pulls?direction=desc&per_page=100&sort=updated&state=all".to_string();
    let rev_base = "/repos/org/repo/pulls/2/reviews?per_page=100".to_string();
    let sides = check(Case::new("rr_pages", Pass::Reviews).setup(move |gh| {
        gh.get(
            "/repos/org/repo/pulls?page=1",
            vec![
                Scripted::ok(&json!([pr_list_json(2, "2020-05-05T12:00:00Z")]))
                    .paged(&prs_base, 1, 2),
            ],
        );
        gh.get(
            "/repos/org/repo/pulls?page=2",
            vec![
                Scripted::ok(&json!([pr_list_json(3, "2020-05-04T12:00:00Z")]))
                    .paged(&prs_base, 2, 2),
            ],
        );
        gh.get(
            "/repos/org/repo/pulls/2/reviews?page=1",
            vec![Scripted::ok(&json!([review_json(
                95001,
                (11, "alice"),
                "2020-05-05T10:00:00Z",
                "APPROVED",
                None
            )]))
            .paged(&rev_base, 1, 2)],
        );
        gh.get(
            "/repos/org/repo/pulls/2/reviews?page=2",
            vec![Scripted::ok(&json!([review_json(
                95005,
                (12, "bob"),
                "2020-05-05T11:00:00Z",
                "APPROVED",
                None
            )]))
            .paged(&rev_base, 2, 2)],
        );
        gh.get_ok("/repos/org/repo/pulls/3/reviews", &json!([]));
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db reviews restore: processed 1 repos, 5 pages, checked 2, restored 2",
        );
        assert!(
            s.requests()
                .iter()
                .any(|r| r.starts_with("GET /repos/org/repo/pulls/2/reviews?page=2&per_page=100 ")),
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn forks_restore() {
    let sides = check(
        Case::new("rf_basic", Pass::Forks)
            // fork 8002 already recorded (forkee + ForkEvent payload)
            .seed(&seed_event(1600, "ForkEvent", REPO, REPO_ID, (12, "bob"), "2020-05-02T09:00:00Z"))
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(8002, 1600, 'repo', 'bob/repo', 12, '2020-05-02 09:00:00', 0, 0, 0, 0, 12, 500, 'org/repo', '2020-05-02 09:00:00');")
            .seed("insert into gha_payloads(event_id, forkee_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at) values(1600, 8002, 'bob', 500, 'org/repo', 'ForkEvent', '2020-05-02 09:00:00');")
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/forks",
                    &json!([
                        fork_json(8001, (14, "dave"), "2020-05-03T10:00:00Z", 5),
                        fork_json(8002, (12, "bob"), "2020-05-02T09:00:00Z", 0),
                        fork_json(8003, (15, "erin"), OLD, 1),
                        fork_json(8004, (15, "erin"), "2020-05-01T09:00:00Z", 1),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processed 1 repos, 1 pages, checked 2, restored 1",
        );
        s.expect_no_prefix(0, "targeted postprocess ");
        assert!(s.requests().iter().any(|r| r.starts_with(&format!("GET /repos/org/repo/forks?page=1&per_page=100&sort=newest accept={MERCY_ACCEPT} auth=tok1"))), "{:?}", s.requests());
        assert_eq!(
            s.query("select id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_created_at from gha_forkees order by id"),
            vec![
                vec!["8001".to_string(), (FORK_BASE + 8001).to_string(), "repo".to_string(), "dave/repo".to_string(), "14".to_string(), "2020-05-02T10:00:00Z".to_string(), "5".to_string(), "2".to_string(), "1".to_string(), "5".to_string(), "14".to_string(), "2020-05-03T10:00:00Z".to_string()],
                vec!["8002".to_string(), "1600".to_string(), "repo".to_string(), "bob/repo".to_string(), "12".to_string(), "2020-05-02T09:00:00Z".to_string(), "0".to_string(), "0".to_string(), "0".to_string(), "0".to_string(), "12".to_string(), "2020-05-02T09:00:00Z".to_string()],
            ]
        );
        assert_eq!(
            s.query("select event_id, coalesce(action, '-'), forkee_id, dup_type from gha_payloads where event_id > 1600"),
            vec![vec![(FORK_BASE + 8001).to_string(), "-".to_string(), "8001".to_string(), "ForkEvent".to_string()]]
        );
        assert_eq!(
            s.query("select login from gha_actors where id = 14"),
            vec![vec!["dave".to_string()]]
        );
    });
}

#[test]
fn forks_restore_paging() {
    let base = "/repos/org/repo/forks?per_page=100&sort=newest".to_string();
    let sides = check(Case::new("rf_pages", Pass::Forks).setup(move |gh| {
        gh.get(
            "/repos/org/repo/forks?page=1",
            vec![Scripted::ok(&json!([fork_json(
                8001,
                (14, "dave"),
                "2020-05-03T10:00:00Z",
                5
            )]))
            .paged(&base, 1, 2)],
        );
        gh.get(
            "/repos/org/repo/forks?page=2",
            vec![Scripted::ok(&json!([fork_json(
                8005,
                (15, "erin"),
                "2020-05-02T10:00:00Z",
                0
            )]))
            .paged(&base, 2, 2)],
        );
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db forks restore: processed 1 repos, 2 pages, checked 2, restored 2",
        );
        assert_eq!(s.count("select count(*) from gha_forkees"), 2);
    });
}

#[test]
fn releases_restore() {
    let sides = check(
        Case::new("rl_basic", Pass::Releases)
            .seed("insert into gha_releases(id, event_id, tag_name, target_commitish, name, draft, author_id, prerelease, created_at, published_at, body, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at, dup_author_login) values(9003, 1000, 'v0.9', 'main', 'old', false, 12, false, '2020-05-10 10:00:00', '2020-05-10 10:00:00', null, 12, 'bob', 500, 'org/repo', 'ReleaseEvent', '2020-05-10 10:00:00', 'bob');")
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/releases",
                    &json!([
                        release_json(
                            9001,
                            "v1.0",
                            "2020-06-01T09:00:00Z",
                            Some("2020-06-01T10:00:00Z"),
                            vec![
                                asset_json(9101, "tool-linux.tar.gz", Some((14, "dave"))),
                                asset_json(9102, "tool-darwin.tar.gz", None),
                            ],
                        ),
                        release_json(9002, "v1.0-rc1", "2020-05-20T10:00:00Z", None, vec![]),
                        release_json(9003, "v0.9", "2020-05-10T10:00:00Z", Some("2020-05-10T10:00:00Z"), vec![]),
                        release_json(9004, "v0.1", OLD, Some(OLD), vec![]),
                        release_json(9005, "v0.5", "2020-05-01T10:00:00Z", Some("2020-05-01T10:00:00Z"), vec![]),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db releases restore: processing 1 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db releases restore: processed 1 repos, 1 pages, checked 3, restored 2",
        );
        assert_eq!(
            s.query("select id, event_id, tag_name, target_commitish, coalesce(name, '-'), draft, author_id, prerelease, created_at, coalesce(published_at::text, '-'), coalesce(body, '-'), dup_actor_login, dup_created_at from gha_releases order by id"),
            vec![
                vec!["9001".to_string(), (RELEASE_BASE + 9001).to_string(), "v1.0".to_string(), "main".to_string(), "Release v1.0".to_string(), "false".to_string(), "12".to_string(), "false".to_string(), "2020-06-01T10:00:00Z".to_string(), "2020-06-01 10:00:00".to_string(), "Notes for v1.0".to_string(), "bob".to_string(), "2020-06-01T10:00:00Z".to_string()],
                vec!["9002".to_string(), (RELEASE_BASE + 9002).to_string(), "v1.0-rc1".to_string(), "main".to_string(), "Release v1.0-rc1".to_string(), "false".to_string(), "12".to_string(), "true".to_string(), "2020-05-20T10:00:00Z".to_string(), "-".to_string(), "Notes for v1.0-rc1".to_string(), "bob".to_string(), "2020-05-20T10:00:00Z".to_string()],
                vec!["9003".to_string(), "1000".to_string(), "v0.9".to_string(), "main".to_string(), "old".to_string(), "false".to_string(), "12".to_string(), "false".to_string(), "2020-05-10T10:00:00Z".to_string(), "2020-05-10 10:00:00".to_string(), "-".to_string(), "bob".to_string(), "2020-05-10T10:00:00Z".to_string()],
            ]
        );
        assert_eq!(
            s.query("select id, event_id, name, coalesce(label, '-'), uploader_id, content_type, state, size, download_count, created_at, updated_at, dup_actor_login, dup_uploader_login from gha_assets order by id"),
            vec![
                vec!["9101".to_string(), (RELEASE_BASE + 9001).to_string(), "tool-linux.tar.gz".to_string(), "".to_string(), "14".to_string(), "application/gzip".to_string(), "uploaded".to_string(), "12345".to_string(), "7".to_string(), "2020-06-01T10:05:00Z".to_string(), "2020-06-01T10:06:00Z".to_string(), "bob".to_string(), "dave".to_string()],
                vec!["9102".to_string(), (RELEASE_BASE + 9001).to_string(), "tool-darwin.tar.gz".to_string(), "".to_string(), "12".to_string(), "application/gzip".to_string(), "uploaded".to_string(), "12345".to_string(), "7".to_string(), "2020-06-01T10:05:00Z".to_string(), "2020-06-01T10:06:00Z".to_string(), "bob".to_string(), "bob".to_string()],
            ]
        );
        assert_eq!(
            s.query(
                "select release_id, event_id, asset_id from gha_releases_assets order by asset_id"
            ),
            vec![
                vec![
                    "9001".to_string(),
                    (RELEASE_BASE + 9001).to_string(),
                    "9101".to_string()
                ],
                vec![
                    "9001".to_string(),
                    (RELEASE_BASE + 9001).to_string(),
                    "9102".to_string()
                ],
            ]
        );
        assert_eq!(
            s.query("select event_id, action, release_id, dup_type, dup_created_at from gha_payloads order by event_id"),
            vec![
                vec![(RELEASE_BASE + 9001).to_string(), "published".to_string(), "9001".to_string(), "ReleaseEvent".to_string(), "2020-06-01T10:00:00Z".to_string()],
                vec![(RELEASE_BASE + 9002).to_string(), "published".to_string(), "9002".to_string(), "ReleaseEvent".to_string(), "2020-05-20T10:00:00Z".to_string()],
            ]
        );
    });
}

fn gql_route(gh: &FakeGitHub, pages: Vec<Scripted>) {
    gh.route("POST", "/graphql", pages);
}

#[test]
fn stars_restore_over_graphql() {
    let sides = check(
        Case::new("rs_basic", Pass::Stars)
            .seed(&seed_event(
                1700,
                "WatchEvent",
                REPO,
                REPO_ID,
                (11, "alice"),
                "2020-05-01T10:00:00Z",
            ))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![
                        Scripted::ok(&gql_page(
                            &[
                                ("2020-05-01T10:00:00Z", "alice", 11),
                                ("2020-05-02T10:00:00Z", "dave", 14),
                                ("2020-05-03T10:00:00Z", "", 16),
                                ("2020-05-03T10:00:00Z", "zero", 0),
                            ],
                            true,
                            "cursor-1",
                        )),
                        Scripted::ok(&gql_page(&[(OLD, "old", 15)], true, "cursor-2")),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processing 1 repos, recent date: <recent>",
        );
        // page 2 has nothing recent: stop even though hasPreviousPage
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 2 pages, checked 2, restored 1",
        );
        s.expect_no_prefix(0, "targeted postprocess ");
        let expected_id = devstatscode::restore::negative_artificial_id(&[
            "WatchEvent",
            "14",
            REPO,
            "2020-05-02 10:00:00",
        ]);
        assert_eq!(
            s.query("select id, type, actor_id, repo_id, org_id, created_at, dup_actor_login from gha_events where id < 0"),
            vec![vec![expected_id.to_string(), "WatchEvent".to_string(), "14".to_string(), "500".to_string(), "1".to_string(), "2020-05-02T10:00:00Z".to_string(), "dave".to_string()]]
        );
        assert_eq!(
            s.query("select event_id, action, dup_type from gha_payloads"),
            vec![vec![
                expected_id.to_string(),
                "started".to_string(),
                "WatchEvent".to_string()
            ]]
        );
        let bodies = s.graphql_bodies();
        assert_eq!(bodies.len(), 2);
        assert_eq!(
            bodies[0],
            r#"{"query":"query($o: String!, $r: String!, $b: String) { repository(owner: $o, name: $r) { stargazerCount stargazers(last: 100, before: $b, orderBy: {field: STARRED_AT, direction: ASC}) { pageInfo { hasPreviousPage startCursor } edges { starredAt node { login databaseId } } } } }","variables":{"o":"org","r":"repo"}}"#
        );
        assert!(
            bodies[1].ends_with(r#""variables":{"b":"cursor-1","o":"org","r":"repo"}}"#),
            "{}",
            bodies[1]
        );
        assert!(
            s.requests()
                .iter()
                .all(|r| !r.starts_with("POST") || r.contains(" auth=tok1 ")),
            "{:?}",
            s.requests()
        );
    });
}

#[test]
fn stars_restore_needs_a_token() {
    let sides = check(
        Case::new("rs_notoken", Pass::Stars)
            .oauth(Some("-"))
            .setup(|_| {}),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo: stars restore needs GHA2DB_GITHUB_OAUTH token(s), skipping",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 0 pages, checked 0, restored 0",
        );
        assert!(!s.requests().iter().any(|r| r.starts_with("POST")));
    });
}

#[test]
fn stars_restore_graphql_errors() {
    let sides = check(Case::new("rs_500", Pass::Stars).setup(|gh| {
        gql_route(gh, vec![Scripted::raw(500, "text/plain", "boom")]);
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo: stargazers graphql: graphql status 500 (token 1/1): boom, skipping",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 0 pages, checked 0, restored 0",
        );
    });
    let sides = check(Case::new("rs_gqlerr", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![Scripted::ok(
                &json!({"errors": [{"message": "Could not resolve to a Repository"}]}),
            )],
        );
    }));
    both(&sides, |s| {
        s.expect_line(0, "org/repo: stargazers graphql: graphql (token 1/1): Could not resolve to a Repository, skipping");
    });
    let sides = check(Case::new("rs_ratelimit", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![
                Scripted::raw(429, "application/json", r#"{"message":"slow down"}"#)
                    .header("Retry-After", "3600"),
            ],
        );
    }));
    both(&sides, |s| {
        s.expect_line(0, r#"org/repo: stargazers graphql: graphql rate limited (token 1/1), reset in <dur>: {"message":"slow down"}, skipping"#);
    });
    let sides = check(Case::new("rs_retry", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![
                Scripted::raw(403, "application/json", r#"{"message":"abuse"}"#)
                    .header("Retry-After", "1"),
                Scripted::ok(&gql_page(
                    &[("2020-05-02T10:00:00Z", "dave", 14)],
                    false,
                    "",
                )),
            ],
        );
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 1, restored 1",
        );
        assert_eq!(s.graphql_bodies().len(), 2);
    });
    let reset = (devstats_compat::github::now_unix() + 3600).to_string();
    let sides = check(Case::new("rs_xreset", Pass::Stars).setup(move |gh| {
        gql_route(
            gh,
            vec![Scripted::raw(403, "application/json", "{}").header("X-RateLimit-Reset", &reset)],
        );
    }));
    both(&sides, |s| {
        s.expect_line(0, "org/repo: stargazers graphql: graphql rate limited (token 1/1), reset in <dur>: {}, skipping");
    });
}

/// Bug 50: the live API answers an empty stargazers page with
/// `"startCursor": null` (and `"data": null` next to top-level errors); Go's
/// `encoding/json` leaves such fields at their zero value, Rust's serde
/// rejected them (`invalid type: null, expected a string`) so every repo of
/// the stars restore was skipped in production. Every field of the GraphQL
/// response now tolerates `null` like Go.
#[test]
fn stars_restore_tolerates_graphql_nulls() {
    let sides = check(Case::new("rs_nullcursor", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![Scripted::ok(&json!({
                "data": {"repository": {"stargazers": {
                    "pageInfo": {"hasPreviousPage": false, "startCursor": null},
                    "edges": []
                }}}
            }))],
        );
    }));
    both(&sides, |s| {
        s.expect_no_prefix(0, "org/repo: stargazers graphql:");
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        assert_eq!(s.graphql_bodies().len(), 1);
    });
    let sides = check(Case::new("rs_nulledges", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![Scripted::ok(&json!({
                "data": {"repository": {"stargazers": {
                    "pageInfo": null,
                    "edges": [
                        {"starredAt": null, "node": {"login": "nostar", "databaseId": 17}},
                        {"starredAt": "2020-05-02T11:00:00Z", "node": null},
                        {"starredAt": "2020-05-02T12:00:00Z", "node": {"login": null, "databaseId": 18}},
                        {"starredAt": "2020-05-02T13:00:00Z", "node": {"login": "nullid", "databaseId": null}},
                        {"starredAt": "2020-05-02T10:00:00Z", "node": {"login": "dave", "databaseId": 14}}
                    ]
                }}},
                "errors": null
            }))],
        );
    }));
    both(&sides, |s| {
        s.expect_no_prefix(0, "org/repo: stargazers graphql:");
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 1, restored 1",
        );
        assert_eq!(
            s.query("select dup_actor_login, created_at from gha_events where type = 'WatchEvent' order by created_at"),
            vec![vec!["dave".to_string(), "2020-05-02T10:00:00Z".to_string()]]
        );
    });
    let sides = check(Case::new("rs_nulldata", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![Scripted::ok(
                &json!({"data": null, "errors": [{"message": "Bad credentials"}, {"message": null}]}),
            )],
        );
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo: stargazers graphql: graphql (token 1/1): Bad credentials, skipping",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 0 pages, checked 0, restored 0",
        );
    });
    let sides = check(Case::new("rs_nullrepo", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![Scripted::ok(&json!({"data": {"repository": null}}))],
        );
    }));
    both(&sides, |s| {
        s.expect_no_prefix(0, "org/repo: stargazers graphql:");
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 0, restored 0",
        );
    });
}

const STARS_UNAVAILABLE: &str = "ghapi2db stars restore: stargazer lists unavailable for 1/1 repos (GitHub restricted stargazer/watcher lists to repository admins on 2026-06-30), star events cannot be restored";

/// Bug 62: GitHub hides stargazer lists from non-admins since 2026-06-30 -
/// the connection comes back empty without any error while `stargazerCount`
/// still works; report that honestly instead of a silent "checked 0".
#[test]
fn stars_restore_reports_unavailable_lists() {
    let sides = check(Case::new("rs_unavail", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![
                Scripted::ok(&gql_page_count(&[], false, "", 1234)),
                Scripted::ok(&gql_page_count(&[], false, "", 1234)),
            ],
        );
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        s.expect_line(0, STARS_UNAVAILABLE);
        s.expect_no_prefix(0, "org/repo: stargazer list unavailable");
        s.expect_no_prefix(0, "org/repo: stargazers graphql:");
        assert_eq!(s.graphql_bodies().len(), 1);
        assert_eq!(
            s.count("select count(*) from gha_events where type = 'WatchEvent'"),
            0
        );
    });
    // debug names the repo and its star count
    let sides = check(
        Case::new("rs_unavail_dbg", Pass::Stars)
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                gql_route(gh, vec![Scripted::ok(&gql_page_count(&[], true, "c1", 7))]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "org/repo: stargazer list unavailable (7 stars), skipping",
        );
        s.expect_line(0, STARS_UNAVAILABLE);
        assert_eq!(s.graphql_bodies().len(), 1);
    });
    // a repo nobody starred is not "unavailable"
    let sides = check(Case::new("rs_nostars", Pass::Stars).setup(|gh| {
        gql_route(gh, vec![Scripted::ok(&gql_page_count(&[], false, "", 0))]);
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        s.expect_no_prefix(0, "ghapi2db stars restore: stargazer lists unavailable");
    });
    // a visible list whose page 1 is all recent and page 2 empty: only page 1 decides
    let sides = check(Case::new("rs_page2empty", Pass::Stars).setup(|gh| {
        gql_route(
            gh,
            vec![
                Scripted::ok(&gql_page_count(
                    &[("2020-05-02T10:00:00Z", "dave", 14)],
                    true,
                    "cursor-1",
                    50,
                )),
                Scripted::ok(&gql_page_count(&[], false, "", 50)),
            ],
        );
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 2 pages, checked 1, restored 1",
        );
        s.expect_no_prefix(0, "ghapi2db stars restore: stargazer lists unavailable");
        assert_eq!(s.graphql_bodies().len(), 2);
    });
}

#[test]
fn stars_restore_falls_back_to_the_next_token() {
    let sides = check(
        Case::new("rs_tokens", Pass::Stars)
            .oauth(Some("@tok1,tok2"))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![
                        Scripted::raw(403, "application/json", r#"{"message":"forbidden"}"#)
                            .header("Retry-After", "3600"),
                        Scripted::ok(&gql_page(
                            &[("2020-05-02T10:00:00Z", "dave", 14)],
                            false,
                            "",
                        )),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 1, restored 1",
        );
        let posts: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| r.starts_with("POST"))
            .collect();
        assert_eq!(posts.len(), 2, "{posts:#?}");
        assert!(
            posts.iter().any(|r| r.contains(" auth=tok1 "))
                && posts.iter().any(|r| r.contains(" auth=tok2 ")),
            "{posts:#?}"
        );
    });
}

#[test]
fn stars_restore_hash_conflict() {
    let id = devstatscode::restore::negative_artificial_id(&[
        "WatchEvent",
        "14",
        REPO,
        "2020-05-02 10:00:00",
    ]);
    let sides = check(
        Case::new("rs_conflict", Pass::Stars)
            .seed(&seed_event(
                id,
                "PushEvent",
                REPO,
                REPO_ID,
                (12, "bob"),
                "2020-05-02T11:00:00Z",
            ))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&gql_page(
                        &[("2020-05-02T10:00:00Z", "dave", 14)],
                        false,
                        "",
                    ))],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, &format!("hash id {id} conflict: existing (PushEvent, org/repo, 12, 2020-05-02 11:00:00 +0000 +0000) vs new (WatchEvent, org/repo, 14, 2020-05-02 10:00:00 +0000 UTC), skipping"));
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 1, restored 0",
        );
    });
}

#[test]
fn all_passes_run_in_order() {
    let sides = check(Case::new("all", Pass::All).setup(|gh| {
        gh.get_ok(
            "/repos/org/repo/license",
            &license_json("mit", "MIT License"),
        );
        gh.get_ok("/repos/org/repo/languages", &json!({"Go": 10}));
        gh.get_ok(&feed_path(REPO), &json!([]));
        gh.get_ok(&issues_listing_path(REPO), &json!([]));
        gh.get_ok(&events_path(REPO), &json!([]));
        gh.get_ok(&commits_path(REPO), &json!([]));
        empty_restores(gh, REPO);
        gql_route(gh, vec![Scripted::ok(&gql_page(&[], false, ""))]);
        gh.get_ok("/repos/org/repo", &repo_json(REPO_ID, REPO, 77, [5, 2, 4]));
    }));
    both(&sides, |s| {
        let lines = s.lines(0);
        let pos = |prefix: &str| {
            lines
                .iter()
                .position(|l| l.starts_with(prefix))
                .unwrap_or_else(|| panic!("no {prefix:?} in {lines:#?}"))
        };
        let order = [
            pos("Checking license on 1 repos"),
            pos("Checking programming languages on 1 repos"),
            pos("ghapi2db repo events: processing 1 repos"),
            pos("ghapi2db issues prs: processing 1 repos"),
            pos("ghapi2db.go: Processing 1 repos - GHAPI Events part"),
            pos("ghapi2db.go: Processing 1 repos - GHAPI commits part"),
            pos("ghapi2db comments restore: processing 1 repos"),
            pos("ghapi2db reviews restore: processing 1 repos"),
            pos("ghapi2db forks restore: processing 1 repos"),
            pos("ghapi2db releases restore: processing 1 repos"),
            pos("ghapi2db stars restore: processing 1 repos"),
            pos("ghapi2db repo stats: processing 1 repos"),
            pos("Time: "),
        ];
        assert!(order.windows(2).all(|w| w[0] < w[1]), "{lines:#?}");
        // no gha_commits rows: the commits pass skips the repo silently
        s.expect_line(0, "GH Commits API calls: 0");
        // an empty feed: one page fetched, nothing to write
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        // no stub rows, an empty listing: one page fetched, nothing to upgrade or synthesize
        s.expect_line(
            0,
            "ghapi2db issues prs: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        s.expect_line(
            0,
            "ghapi2db issues prs: upgraded 0 stub rows of 0 pull requests, attached 0 issue rows",
        );
        // legacy scope: the repository counters come from the API
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 1 repos, snapshots: 1 inserted, 0 refreshed; skipped: 0 without events, 0 unavailable; GH API calls: 1",
        );
    });
}

#[test]
fn comments_restore_is_idempotent() {
    let sides = check(
        Case::new("rc_twice", Pass::Comments)
            .runs(2)
            .seed(&issue_and_pr_seed())
            .setup(|gh| {
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([
                        issue_comment_json(
                            90001,
                            1,
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            None,
                            "First!"
                        ),
                        issue_comment_json(
                            90002,
                            1,
                            (12, "bob"),
                            "2020-05-01T11:00:00Z",
                            None,
                            "Second"
                        ),
                    ]),
                );
                gh.get_ok(
                    &review_comments_path(REPO),
                    &json!([review_comment_json(
                        91001,
                        2,
                        (12, "bob"),
                        "2020-05-02T10:00:00Z",
                        "Nit",
                        None
                    )]),
                );
                gh.get_ok(
                    &commit_comments_path(REPO),
                    &json!([commit_comment_json(
                        92002,
                        (11, "alice"),
                        "2020-05-03T10:00:00Z",
                        "LGTM"
                    )]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 4, restored 4",
        );
        s.expect_line(
            0,
            "targeted postprocess skipped: gha_texts is empty, full structure rebuild pending",
        );
        // the second run finds everything present
        s.expect_line(
            1,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 4, restored 0",
        );
        s.expect_no_prefix(1, "targeted postprocess ");
        assert_eq!(s.count("select count(*) from gha_comments"), 4);
        assert_eq!(s.count("select count(*) from gha_events"), 5);
    });
}

#[test]
fn restore_unreachable_api() {
    let sides = check(
        Case::new("rc_dead", Pass::Comments)
            .dead_api()
            .loose("GetRateLimit(0): ")
            .loose("org/repo issue comments: error: ")
            .loose("org/repo review comments: error: ")
            .loose("org/repo commit comments last page: error: ")
            .loose("org/repo commit comments: error: ")
            .setup(|_| {}),
    );
    both(&sides, |s| {
        s.expect_prefix(0, "GetRateLimit(0): ");
        s.expect_prefix(0, "org/repo issue comments: error: ");
        s.expect_prefix(0, "org/repo review comments: error: ");
        // the failed probe leaves last=1, so the walk still tries page 1
        s.expect_prefix(0, "org/repo commit comments last page: error: ");
        s.expect_prefix(0, "org/repo commit comments: error: ");
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 0 pages, checked 0, restored 0",
        );
        // every call was tried twice and given up: the run says what it lost and ends with status 3
        s.expect_line(
            0,
            &lost_calls(
                4,
                "org/repo commit comments; org/repo commit comments last page; org/repo issue comments; org/repo review comments",
            ),
        );
        assert_eq!(s.code(0), Some(3));
    });
}

// ---------------------------------------------------------------------------
// Scenarios: repository scope and the GraphQL heartbeat (P1-A)
// ---------------------------------------------------------------------------
//
// Default scope: every `gha_repos` repository (one current name per id),
// each pass gated by one GraphQL heartbeat (batches of 50 repositories)
// evaluated once per process. `GHA2DB_GHAPI_RECENT_REPOS_ONLY` (set by
// `Case::new` for every other scenario) keeps the legacy scope.

/// A timestamp inside the (10 years) recent range.
const RECENT_TS: &str = "2020-05-03T10:00:00Z";

const HEARTBEAT_FRAGMENT: &str = "fragment F on Repository { databaseId nameWithOwner isArchived pushedAt stargazerCount forkCount watchers { totalCount } owner { __typename login ... on User { databaseId } ... on Organization { databaseId } } openIssues: issues(states: OPEN) { totalCount } openPRs: pullRequests(states: OPEN) { totalCount } issues(last: 1, orderBy: {field: UPDATED_AT, direction: ASC}) { nodes { updatedAt } } pullRequests(last: 1, orderBy: {field: UPDATED_AT, direction: ASC}) { nodes { updatedAt } } releases(last: 1, orderBy: {field: CREATED_AT, direction: ASC}) { nodes { createdAt publishedAt } } forks(last: 1, orderBy: {field: CREATED_AT, direction: ASC}) { nodes { createdAt } } }";

/// The heartbeat request body for the given (sorted) repositories.
fn hb_query(repos: &[&str]) -> String {
    let mut q = String::from("query { rateLimit { cost remaining }");
    for (i, r) in repos.iter().enumerate() {
        let (org, repo) = r.split_once('/').unwrap();
        q.push_str(&format!(
            " r{i}: repository(owner: \"{org}\", name: \"{repo}\") {{ ...F }}"
        ));
    }
    q.push_str(" } ");
    q.push_str(HEARTBEAT_FRAGMENT);
    json!({"query": q}).to_string()
}

/// One repository of a heartbeat response.
#[derive(Clone, Default)]
struct HbNode {
    id: i64,
    name: &'static str,
    archived: bool,
    pushed_at: Option<&'static str>,
    issue_at: Option<&'static str>,
    pr_at: Option<&'static str>,
    fork_at: Option<&'static str>,
    /// newest release: (createdAt, publishedAt)
    release: Option<(&'static str, Option<&'static str>)>,
    stars: i64,
    owner_id: i64,
    /// the owner is a user account (default: an organization)
    user: bool,
}

impl HbNode {
    fn new(id: i64, name: &'static str) -> Self {
        HbNode {
            id,
            name,
            ..Default::default()
        }
    }
    fn pushed(mut self, at: &'static str) -> Self {
        self.pushed_at = Some(at);
        self
    }
    fn issue(mut self, at: &'static str) -> Self {
        self.issue_at = Some(at);
        self
    }
    fn pr(mut self, at: &'static str) -> Self {
        self.pr_at = Some(at);
        self
    }
    fn fork(mut self, at: &'static str) -> Self {
        self.fork_at = Some(at);
        self
    }
    fn release(mut self, created: &'static str, published: Option<&'static str>) -> Self {
        self.release = Some((created, published));
        self
    }
    fn stars(mut self, n: i64) -> Self {
        self.stars = n;
        self
    }
    fn owner(mut self, id: i64) -> Self {
        self.owner_id = id;
        self
    }
    fn user_owned(mut self) -> Self {
        self.user = true;
        self
    }
    fn archived(mut self) -> Self {
        self.archived = true;
        self
    }
    fn json(&self) -> Value {
        let nodes = |t: Option<&str>, key: &str| -> Value {
            json!({"nodes": t.map(|t| vec![json!({key: t})]).unwrap_or_default()})
        };
        json!({
            "databaseId": self.id,
            "nameWithOwner": self.name,
            "isArchived": self.archived,
            "pushedAt": self.pushed_at,
            "stargazerCount": self.stars,
            "forkCount": 2,
            "watchers": {"totalCount": 4},
            "owner": {
                "__typename": if self.user { "User" } else { "Organization" },
                "login": self.name.split('/').next().unwrap_or(""),
                "databaseId": self.owner_id
            },
            "openIssues": {"totalCount": 3},
            "openPRs": {"totalCount": 1},
            "issues": nodes(self.issue_at, "updatedAt"),
            "pullRequests": nodes(self.pr_at, "updatedAt"),
            "releases": {"nodes": self.release.map(|(c, p)| vec![json!({"createdAt": c, "publishedAt": p})]).unwrap_or_default()},
            "forks": nodes(self.fork_at, "createdAt"),
        })
    }
}

/// A heartbeat response for the aliases `r0..rN`: `Ok(node)` = found,
/// `Err(type)` = `null` plus a GraphQL error of that type on the alias.
fn hb_response(repos: &[Result<HbNode, &str>]) -> Value {
    let mut data = serde_json::Map::new();
    data.insert(
        "rateLimit".to_string(),
        json!({"cost": 1, "remaining": 4999}),
    );
    let mut errors = Vec::new();
    for (i, r) in repos.iter().enumerate() {
        let alias = format!("r{i}");
        match r {
            Ok(n) => {
                data.insert(alias, n.json());
            }
            Err(t) => {
                data.insert(alias.clone(), Value::Null);
                errors.push(json!({
                    "type": t,
                    "path": [alias],
                    "locations": [{"line": 1, "column": 40}],
                    "message": format!("Could not resolve to a Repository ({t}).")
                }));
            }
        }
    }
    let mut out = json!({"data": data});
    if !errors.is_empty() {
        out["errors"] = json!(errors);
    }
    out
}

fn hb_limits_error() -> Value {
    json!({"errors": [{"type": "RESOURCE_LIMITS_EXCEEDED", "message": "Query has complexity of 60200, which exceeds max complexity of 50000"}]})
}

const SCOPE_TWO: &str =
    "ghapi2db scope: 2 repos from gha_repos (2 ids), 0 historical names skipped";

/// The heartbeat summary line: `active` = pushes, issues, PRs, forks,
/// releases, stars.
fn heartbeat_line(repos: usize, queries: usize, outcome: &str, active: [usize; 6]) -> String {
    let [pushes, issues, prs, forks, releases, stars] = active;
    format!(
        "ghapi2db heartbeat: {repos} repos in {queries} GraphQL queries: {outcome}; active since <recent>: pushes {pushes}, issues {issues}, PRs {prs}, forks {forks}, releases {releases}, stars {stars}"
    )
}

#[test]
fn scope_heartbeat_gates_the_forks_pass() {
    let sides = check(
        Case::new("sc_forks", Pass::Forks)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/dormant", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(501, "org/dormant").fork(OLD)),
                        Ok(HbNode::new(REPO_ID, REPO).fork(RECENT_TS)),
                    ]))],
                );
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, SCOPE_TWO);
        s.expect_line(0, "Repos to process (all tracked): [org/dormant org/repo]");
        s.expect_line(0, "Historical names skipped: []");
        s.expect_line(
            0,
            &heartbeat_line(
                2,
                1,
                "2 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 1, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: org/dormant: skipped by heartbeat (no forks since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        // the legacy debug lines are gone
        s.expect_no_prefix(0, "Repos to process from ");
        s.expect_no_prefix(0, "Unique repos: ");
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/dormant/")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("POST /graphql") && r.contains(" auth=tok1 ")),
            "{reqs:?}"
        );
        let bodies = s.graphql_bodies();
        assert_eq!(bodies, vec![hb_query(&["org/dormant", "org/repo"])]);
    });
}

#[test]
fn scope_legacy_flag_keeps_the_recent_repos_scope() {
    // `Case::new` sets GHA2DB_GHAPI_RECENT_REPOS_ONLY: org/dormant has no
    // events, so it is not processed and no heartbeat is sent
    let sides = check(
        Case::new("sc_legacy", Pass::Forks)
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/dormant", None))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "Unique repos: [org/repo]");
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos, recent date: <recent>",
        );
        s.expect_no_prefix(0, "ghapi2db scope: ");
        s.expect_no_prefix(0, "ghapi2db heartbeat: ");
        assert!(s.graphql_bodies().is_empty());
    });
}

#[test]
fn scope_heartbeat_runs_once_for_every_pass() {
    // forks + releases passes: one heartbeat, each pass gated on its own field
    let sides = check(
        Case::new("sc_once", Pass::Forks)
            .all_repos()
            .env("GHA2DB_GHAPISKIPRELEASES", "")
            .seed(&seed_repo(501, "org/dormant", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        // a release created long ago but published recently counts
                        Ok(HbNode::new(501, "org/dormant").release(OLD, Some(RECENT_TS))),
                        Ok(HbNode::new(REPO_ID, REPO)
                            .fork(RECENT_TS)
                            .release(OLD, None)),
                    ]))],
                );
                gh.get_ok("/repos/org/repo/forks", &json!([]));
                gh.get_ok("/repos/org/dormant/releases", &json!([]));
            }),
    );
    both(&sides, |s| {
        assert_eq!(s.count_prefix(0, "ghapi2db scope: "), 1);
        assert_eq!(s.count_prefix(0, "ghapi2db heartbeat: "), 1);
        s.expect_line(
            0,
            &heartbeat_line(
                2,
                1,
                "2 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 1, 1, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db releases restore: processing 1 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/dormant/releases?")),
            "{reqs:?}"
        );
        assert!(
            !reqs
                .iter()
                .any(|r| r.starts_with("GET /repos/org/repo/releases?")),
            "{reqs:?}"
        );
        assert_eq!(s.graphql_bodies().len(), 1);
    });
}

#[test]
fn scope_heartbeat_gates_events_and_commits() {
    let sides = check(
        Case::new("sc_evcm", Pass::Events)
            .all_repos()
            .env("GHA2DB_GHAPISKIPCOMMITS", "")
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/dormant", None))
            .seed(&seed_repo(502, "org/pushed", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(501, "org/dormant")
                            .issue(OLD)
                            .pr(OLD)
                            .pushed(OLD)),
                        Ok(HbNode::new(502, "org/pushed").pushed(RECENT_TS)),
                        Ok(HbNode::new(REPO_ID, REPO).issue(OLD).pr(RECENT_TS)),
                    ]))],
                );
                gh.get_ok(&events_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db scope: 3 repos from gha_repos (3 ids), 0 historical names skipped",
        );
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                1,
                "3 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [1, 0, 1, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db events: org/dormant: skipped by heartbeat (no issue or PR updates since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db events: org/pushed: skipped by heartbeat (no issue or PR updates since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db.go: Processing 1 repos (heartbeat: 2 skipped) - GHAPI Events part",
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 1");
        s.expect_line(
            0,
            "ghapi2db commits: org/dormant: skipped by heartbeat (no pushes since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db commits: org/repo: skipped by heartbeat (no pushes since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db.go: Processing 1 repos (heartbeat: 2 skipped) - GHAPI commits part",
        );
        // org/pushed has no gha_commits: the commits pass skips it itself
        s.expect_line(0, "org/pushed: no date from");
        s.expect_line(0, "GH Commits API calls: 0");
        assert_eq!(s.graphql_bodies().len(), 1);
    });
}

#[test]
fn scope_heartbeat_gates_comments_and_reviews() {
    let sides = check(
        Case::new("sc_cmrv", Pass::Reviews)
            .all_repos()
            .env("GHA2DB_GHAPISKIPCOMMENTS", "")
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/dormant", None))
            .seed(&seed_repo(502, "org/pushed", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(501, "org/dormant").issue(OLD)),
                        // commit comments need no issue/PR activity: pushes open the comments pass
                        Ok(HbNode::new(502, "org/pushed").pushed(RECENT_TS)),
                        Ok(HbNode::new(REPO_ID, REPO).pr(RECENT_TS)),
                    ]))],
                );
                for repo in ["org/pushed", REPO] {
                    gh.get_ok(&issue_comments_path(repo), &json!([]));
                    gh.get_ok(&review_comments_path(repo), &json!([]));
                    gh.get_ok(&commit_comments_path(repo), &json!([]));
                }
                gh.get_ok("/repos/org/repo/pulls", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                1,
                "3 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [1, 0, 1, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: org/dormant: skipped by heartbeat (no issue or PR updates or pushes since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db comments restore: processing 2 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        s.expect_line(0, "org/pushed: no events, using gha_repos id 502");
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 2 repos, 6 pages, checked 0, restored 0",
        );
        s.expect_line(
            0,
            "ghapi2db reviews restore: org/dormant: skipped by heartbeat (no PR updates since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db reviews restore: org/pushed: skipped by heartbeat (no PR updates since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db reviews restore: processing 1 repos (heartbeat: 2 skipped), recent date: <recent>",
        );
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/dormant/")),
            "{reqs:?}"
        );
        assert!(
            !reqs
                .iter()
                .any(|r| r.starts_with("GET /repos/org/pushed/pulls?")),
            "{reqs:?}"
        );
        assert_eq!(s.graphql_bodies().len(), 1);
    });
}

#[test]
fn scope_stars_gate_uses_the_forkees_snapshot() {
    let sides = check(
        Case::new("sc_stars", Pass::Stars)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/nostars", None))
            .seed(&seed_repo(502, "org/same", None))
            .seed(&seed_repo(503, "org/changed", None))
            .seed(&seed_repo(504, "org/fresh", None))
            // org/same: the newest snapshot before the recent date already shows 5 stars
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(502, 2001, 'same', 'org/same', 1, '2010-01-01 00:00:00', 4, 0, 0, 0, 11, 502, 'org/same', '2010-01-01 00:00:00');")
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(502, 2002, 'same', 'org/same', 1, '2010-02-01 00:00:00', 5, 0, 0, 0, 11, 502, 'org/same', '2010-02-01 00:00:00');")
            // org/changed: snapshot 4 stars, GitHub says 5
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(503, 2003, 'changed', 'org/changed', 1, '2010-02-01 00:00:00', 4, 0, 0, 0, 11, 503, 'org/changed', '2010-02-01 00:00:00');")
            // org/fresh: an equal snapshot inside the recent range proves nothing
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(504, 2004, 'fresh', 'org/fresh', 1, '2020-05-01 00:00:00', 5, 0, 0, 0, 11, 504, 'org/fresh', '2020-05-01 00:00:00');")
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![
                        Scripted::ok(&hb_response(&[
                            Ok(HbNode::new(503, "org/changed").stars(5)),
                            Ok(HbNode::new(504, "org/fresh").stars(5)),
                            Ok(HbNode::new(501, "org/nostars").stars(0)),
                            Ok(HbNode::new(REPO_ID, REPO).stars(3)),
                            Ok(HbNode::new(502, "org/same").stars(5)),
                        ])),
                        // stargazer pages for org/changed, org/fresh, org/repo (in order)
                        Scripted::ok(&gql_page(&[], false, "")),
                        Scripted::ok(&gql_page(&[], false, "")),
                        Scripted::ok(&gql_page(&[], false, "")),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                5,
                1,
                "5 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 0, 0, 3],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: org/nostars: skipped by heartbeat (no star changes since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: org/same: skipped by heartbeat (no star changes since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: processing 3 repos (heartbeat: 2 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 3 repos, 3 pages, checked 0, restored 0",
        );
        // repos without events get their ids from gha_repos
        s.expect_line(0, "org/changed: no events, using gha_repos id 503");
        s.expect_line(0, "org/fresh: no events, using gha_repos id 504");
        s.expect_no_prefix(0, "ghapi2db stars restore: org/repo: no");
        let bodies = s.graphql_bodies();
        assert_eq!(bodies.len(), 4, "{bodies:?}");
        assert!(bodies[0].starts_with(r#"{"query":"query { rateLimit"#));
        for (body, repo) in bodies[1..].iter().zip(["changed", "fresh", "repo"]) {
            let vars = format!(r#""variables":{{"o":"org","r":"{repo}"}}"#);
            assert!(body.contains(&vars), "{body}");
        }
    });
}

#[test]
fn scope_current_names_come_from_the_newest_native_event() {
    let sides = check(
        Case::new("sc_names", Pass::Forks)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            // id 500 was org/old-name before the rename (older native event)
            .seed(&seed_repo(REPO_ID, "org/old-name", None))
            .seed(&seed_event(
                900,
                "IssuesEvent",
                "org/old-name",
                REPO_ID,
                (11, "alice"),
                "2019-02-01T10:00:00Z",
            ))
            // a newer artificial event (id >= 2^48) must not make org/older current
            .seed(&seed_repo(REPO_ID, "org/older", None))
            .seed(&seed_event(
                ARTIFICIAL_BASE + 1,
                "IssuesEvent",
                "org/older",
                REPO_ID,
                (11, "alice"),
                "2020-06-01T10:00:00Z",
            ))
            // id 501 never had events: alphabetically first name wins
            .seed(&seed_repo(501, "org/noevents-b", None))
            .seed(&seed_repo(501, "org/noevents-a", None))
            // org/repo is also tracked under id 502 (recreated repository)
            .seed(&seed_repo(502, REPO, None))
            // org/old-name is current for id 503, so it is not historical
            .seed(&seed_repo(503, "org/old-name", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(501, "org/noevents-a")),
                        Ok(HbNode::new(503, "org/old-name")),
                        Ok(HbNode::new(REPO_ID, REPO).fork(RECENT_TS)),
                    ]))],
                );
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db scope: 3 repos from gha_repos (4 ids), 2 historical names skipped",
        );
        s.expect_line(
            0,
            "Repos to process (all tracked): [org/noevents-a org/old-name org/repo]",
        );
        s.expect_line(0, "Historical names skipped: [org/noevents-b org/older]");
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                1,
                "3 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 1, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 2 skipped), recent date: <recent>",
        );
        assert_eq!(
            s.graphql_bodies(),
            vec![hb_query(&["org/noevents-a", "org/old-name", "org/repo"])]
        );
    });
}

#[test]
fn scope_not_found_moved_renamed_and_malformed_repos() {
    let sides = check(
        Case::new("sc_lost", Pass::Forks)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/gone", None))
            .seed(&seed_repo(502, "org/taken", None))
            .seed(&seed_repo(503, "org/renamed", None))
            .seed(&seed_repo(504, "noslash", None))
            .seed(&seed_repo(505, "org/", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Err("NOT_FOUND"),
                        Ok(HbNode::new(503, "neworg/renamed")
                            .fork(RECENT_TS)
                            .owner(77)
                            .archived()),
                        Ok(HbNode::new(REPO_ID, REPO).fork(RECENT_TS)),
                        Ok(HbNode::new(999, "org/taken").fork(RECENT_TS)),
                    ]))],
                );
                gh.get_ok("/repos/org/repo/forks", &json!([]));
                gh.get_ok("/repos/neworg/renamed/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db scope: 6 repos from gha_repos (6 ids), 0 historical names skipped",
        );
        s.expect_line(0, "noslash: not found on GitHub (malformed name), skipping");
        s.expect_line(0, "org/: not found on GitHub (malformed name), skipping");
        s.expect_line(0, "org/gone: not found on GitHub (NOT_FOUND), skipping");
        // the renamed repository is processed under its current name: its gha_repos (and gha_orgs) rows
        // are added the way the event writer adds them (no project here: nothing to warn about)
        s.expect_line(0, "org/renamed: renamed to neworg/renamed on GitHub");
        s.expect_line(0, "neworg/renamed: no events, using gha_repos id 503");
        s.expect_no_prefix(0, "WARNING: repo ");
        assert_eq!(
            s.query(
                "select id, name, org_id, org_login from gha_repos where id = 503 order by name"
            ),
            vec![
                vec!["503", "neworg/renamed", "77", "neworg"],
                vec!["503", "org/renamed", "1", "org"]
            ]
        );
        assert_eq!(
            s.query("select id, login from gha_orgs order by id"),
            vec![vec!["77", "neworg"]]
        );
        s.expect_line(
            0,
            "WARNING: org/taken: resolves to org/taken (id 999) but is tracked as id 502, skipping",
        );
        s.expect_line(
            0,
            &heartbeat_line(
                6,
                1,
                "2 found, 3 not found, 1 moved, 0 unknown, 1 archived",
                [0, 0, 0, 2, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 2 repos (heartbeat: 4 skipped), recent date: <recent>",
        );
        // not found / moved / malformed repos get no per-pass skip line
        assert_eq!(s.count_prefix(0, "ghapi2db forks restore: org/"), 0);
        assert_eq!(s.count_prefix(0, "ghapi2db forks restore: noslash"), 0);
        s.expect_no_prefix(0, "WARNING: ghapi2db forks restore: malformed repo name");
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/neworg/renamed/forks?")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/taken/")
                || r.contains("/repos/org/gone/")
                || r.contains("/repos/org/renamed/")),
            "{reqs:?}"
        );
        assert_eq!(
            s.graphql_bodies(),
            vec![hb_query(&[
                "org/gone",
                "org/renamed",
                "org/repo",
                "org/taken"
            ])]
        );
    });
}

#[test]
fn scope_heartbeat_failures_fail_open() {
    // every token fails: the repos are unknown = processed by every pass
    let sides = check(
        Case::new("sc_hb500", Pass::Forks)
            .all_repos()
            .oauth(Some("tok1,tok2"))
            .seed(&seed_repo(501, "org/dormant", None))
            .setup(|gh| {
                gql_route(gh, vec![Scripted::raw(500, "text/plain", "boom")]);
                gh.get_ok("/repos/org/repo/forks", &json!([]));
                gh.get_ok("/repos/org/dormant/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "WARNING: ghapi2db heartbeat: 2 repos unknown (graphql status 500 (token 2/2): boom), processing them in every pass",
        );
        s.expect_line(
            0,
            &heartbeat_line(
                2,
                1,
                "0 found, 0 not found, 0 moved, 2 unknown, 0 archived",
                [0, 0, 0, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 2 repos (heartbeat: 0 skipped), recent date: <recent>",
        );
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/dormant/forks?")),
            "{reqs:?}"
        );
        assert_eq!(s.graphql_bodies().len(), 2);
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("POST /graphql") && r.contains(" auth=tok2 ")),
            "{reqs:?}"
        );
    });
    // a top-level GraphQL error without a path is a batch failure too
    let sides = check(
        Case::new("sc_hberr", Pass::Forks)
            .all_repos()
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(
                        &json!({"errors": [{"message": "Something went wrong while executing your query."}]}),
                    )],
                );
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "WARNING: ghapi2db heartbeat: 1 repos unknown (graphql (token 1/1): Something went wrong while executing your query.), processing them in every pass",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
        );
    });
    // a rate limited token is skipped for the next one
    let sides = check(
        Case::new("sc_hb429", Pass::Forks)
            .all_repos()
            .oauth(Some("tok1,tok2"))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![
                        Scripted::raw(429, "application/json", r#"{"message":"slow down"}"#)
                            .header("Retry-After", "3600"),
                        Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, REPO))])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                1,
                1,
                "1 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 0 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        s.expect_no_prefix(0, "WARNING: ghapi2db heartbeat");
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("POST /graphql") && r.contains(" auth=tok2 ")),
            "{reqs:?}"
        );
        assert_eq!(s.graphql_bodies().len(), 2);
    });
    // no token at all: no heartbeat, everything is processed
    let sides = check(
        Case::new("sc_hbnotok", Pass::Forks)
            .all_repos()
            .oauth(Some("-"))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "WARNING: ghapi2db heartbeat needs GHA2DB_GITHUB_OAUTH token(s), processing every repo in every pass",
        );
        s.expect_no_prefix(0, "ghapi2db heartbeat: ");
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
        );
        assert!(s.graphql_bodies().is_empty());
    });
}

#[test]
fn scope_resource_limits_split_the_batch() {
    let sides = check(
        Case::new("sc_split", Pass::Forks)
            .all_repos()
            .seed(&seed_repo(501, "org/a", None))
            .seed(&seed_repo(502, "org/b", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![
                        // the 3-repos query is rejected, the halves ([org/a], [org/b, org/repo]) work
                        Scripted::ok(&hb_limits_error()),
                        Scripted::ok(&hb_response(&[Ok(
                            HbNode::new(501, "org/a").fork(RECENT_TS)
                        )])),
                        Scripted::ok(&hb_response(&[
                            Ok(HbNode::new(502, "org/b")),
                            Ok(HbNode::new(REPO_ID, REPO).fork(RECENT_TS)),
                        ])),
                    ],
                );
                gh.get_ok("/repos/org/a/forks", &json!([]));
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                3,
                "3 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 2, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 2 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        s.expect_no_prefix(0, "WARNING: ghapi2db heartbeat");
        assert_eq!(
            s.graphql_bodies(),
            vec![
                hb_query(&["org/a", "org/b", "org/repo"]),
                hb_query(&["org/a"]),
                hb_query(&["org/b", "org/repo"]),
            ]
        );
    });
    // a single repository whose query is still rejected is unknown
    let sides = check(Case::new("sc_split1", Pass::Forks).all_repos().setup(|gh| {
        gql_route(gh, vec![Scripted::ok(&hb_limits_error())]);
        gh.get_ok("/repos/org/repo/forks", &json!([]));
    }));
    both(&sides, |s| {
        s.expect_line(
            0,
            "WARNING: ghapi2db heartbeat: 1 repos unknown (graphql query rejected: Query has complexity of 60200, which exceeds max complexity of 50000), processing them in every pass",
        );
        s.expect_line(
            0,
            &heartbeat_line(
                1,
                1,
                "0 found, 0 not found, 0 moved, 1 unknown, 0 archived",
                [0, 0, 0, 0, 0, 0],
            ),
        );
        assert_eq!(s.graphql_bodies().len(), 1);
    });
}

#[test]
fn scope_batches_of_fifty() {
    let mut seed = String::new();
    for i in 0..120 {
        seed.push_str(&seed_repo(1000 + i, &format!("org/r{i:03}"), None));
    }
    let seed_c = seed.clone();
    let sides = check(
        Case::new("sc_batches", Pass::Forks)
            .all_repos()
            .seed(&seed_c)
            .setup(|gh| {
                // sorted names: org/r000..org/r119 then org/repo (121 repos, 3 batches)
                let mut names: Vec<String> = (0..120).map(|i| format!("org/r{i:03}")).collect();
                names.push(REPO.to_string());
                let mut pages = Vec::new();
                for chunk in names.chunks(50) {
                    let nodes: Vec<Result<HbNode, &str>> = chunk
                        .iter()
                        .map(|n| {
                            let leaked: &'static str = Box::leak(n.clone().into_boxed_str());
                            let id = if n == REPO {
                                REPO_ID
                            } else {
                                1000 + n[5..].parse::<i64>().unwrap()
                            };
                            let node = HbNode::new(id, leaked);
                            Ok(if n == "org/r007" || n == REPO {
                                node.fork(RECENT_TS)
                            } else {
                                node
                            })
                        })
                        .collect();
                    pages.push(Scripted::ok(&hb_response(&nodes)));
                }
                gql_route(gh, pages);
                gh.get_ok("/repos/org/r007/forks", &json!([]));
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db scope: 121 repos from gha_repos (121 ids), 0 historical names skipped",
        );
        s.expect_line(
            0,
            &heartbeat_line(
                121,
                3,
                "121 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 2, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 2 repos (heartbeat: 119 skipped), recent date: <recent>",
        );
        let bodies = s.graphql_bodies();
        assert_eq!(bodies.len(), 3);
        assert!(
            bodies[0].contains(r#"r49: repository(owner: \"org\", name: \"r049\")"#),
            "{}",
            bodies[0]
        );
        assert!(!bodies[0].contains("r50:"), "{}", bodies[0]);
        assert!(
            bodies[2].contains(r#"r20: repository(owner: \"org\", name: \"repo\")"#),
            "{}",
            bodies[2]
        );
    });
}

#[test]
fn scope_single_repo_and_date_range_bypass_the_heartbeat() {
    // REPO: every tracked repository is listed, no heartbeat, the pass filters
    let sides = check(
        Case::new("sc_single", Pass::Forks)
            .all_repos()
            .env("REPO", "org/dormant")
            .seed(&seed_repo(501, "org/dormant", None))
            .setup(|gh| {
                gh.get_ok("/repos/org/dormant/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, SCOPE_TWO);
        s.expect_no_prefix(0, "ghapi2db heartbeat: ");
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 2 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processed 1 repos, 1 pages, checked 0, restored 0",
        );
        assert!(s.graphql_bodies().is_empty());
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/dormant/forks?")),
            "{reqs:?}"
        );
        assert!(
            !reqs
                .iter()
                .any(|r| r.starts_with("GET /repos/org/repo/forks?")),
            "{reqs:?}"
        );
    });
    // DTFROM/DTTO: the events and commits passes are not gated
    let sides = check(
        Case::new("sc_dtfrom", Pass::Commits)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .env("DTFROM", "2020-05-01 00:00:00")
            .seed(&seed_repo(501, "org/dormant", None))
            .setup(|_| {}),
    );
    both(&sides, |s| {
        s.expect_line(0, SCOPE_TWO);
        s.expect_no_prefix(0, "ghapi2db heartbeat: ");
        s.expect_line(0, "ghapi2db.go: Processing 2 repos - GHAPI commits part");
        // with DTFROM the pass queries every repo (nothing is scripted → 404)
        s.expect_line(0, "Warning: not found: org/dormant");
        s.expect_line(0, "Warning: not found: org/repo");
        s.expect_line(0, "GH Commits API calls: 2");
        assert!(s.graphql_bodies().is_empty());
    });
}

// ---- repo stats pass (P1-D): one gha_forkees snapshot per repository per run ----

/// The `Accept` header go-github v38 `Repositories.Get` sends.
const REPO_GET_ACCEPT: &str = "application/vnd.github.scarlet-witch-preview+json, application/vnd.github.mercy-preview+json, application/vnd.github.baptiste-preview+json, application/vnd.github.nebula-preview+json";

/// A `GET /repos/{o}/{r}` body: `counters` = stargazers, forks, open issues
/// (REST: including PRs; `watchers_count` = stargazers).
fn repo_json(id: i64, full_name: &str, owner_id: i64, counters: [i64; 3]) -> Value {
    let [stars, forks, open_issues] = counters;
    let (owner, name) = full_name.split_once('/').unwrap();
    json!({
        "id": id,
        "node_id": "R_kgDO",
        "name": name,
        "full_name": full_name,
        "owner": {"login": owner, "id": owner_id, "type": "Organization"},
        "private": false,
        "fork": false,
        "created_at": "2019-01-01T00:00:00Z",
        "updated_at": "2020-05-01T00:00:00Z",
        "pushed_at": "2020-05-01T00:00:00Z",
        "stargazers_count": stars,
        "watchers_count": stars,
        "forks_count": forks,
        "open_issues_count": open_issues,
        "subscribers_count": 9,
        "default_branch": "main",
    })
}

const REPO_STATS_COLS: &str = "select id, event_id, name, full_name, owner_id, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at, updated_at > '2025-01-01' from gha_forkees order by id, event_id";

/// A `gha_forkees` row as `REPO_STATS_COLS` renders it: `event` = the
/// anchoring event (id, actor id, created at), `counters` = stars, forks,
/// open issues.
fn repo_stats_row(
    id: i64,
    full_name: &str,
    owner_id: i64,
    counters: [i64; 3],
    event: (&str, i64, &str),
    dup_repo_name: &str,
) -> Vec<String> {
    let [stars, forks, open_issues] = counters;
    let (event_id, actor_id, dup_created_at) = event;
    let name = full_name
        .split_once('/')
        .map(|(_, n)| n)
        .unwrap_or(full_name);
    vec![
        id.to_string(),
        event_id.to_string(),
        name.to_string(),
        full_name.to_string(),
        owner_id.to_string(),
        stars.to_string(),
        forks.to_string(),
        open_issues.to_string(),
        stars.to_string(),
        actor_id.to_string(),
        id.to_string(),
        dup_repo_name.to_string(),
        dup_created_at.to_string(),
        "true".to_string(),
    ]
}

#[test]
fn repo_stats_snapshot_comes_from_the_heartbeat() {
    let sides = check(
        Case::new("rs_hb", Pass::RepoStats)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/noev", None))
            .seed(&seed_repo(502, "org/gone", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Err("NOT_FOUND"),
                        Ok(HbNode::new(501, "org/noev").owner(77)),
                        Ok(HbNode::new(REPO_ID, REPO).stars(5).owner(77)),
                    ]))],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                1,
                "2 found, 1 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 0, 0, 1],
            ),
        );
        s.expect_line(0, "org/gone: not found on GitHub (NOT_FOUND), skipping");
        s.expect_line(
            0,
            "ghapi2db repo stats: processing 2 repos (heartbeat: 1 skipped)",
        );
        s.expect_line(0, "ghapi2db repo stats: org/noev: no events, skipping");
        // heartbeat semantics → GH Archive semantics: watchers = stargazers, open issues = issues + PRs
        s.expect_line(
            0,
            "ghapi2db repo stats: org/repo: 5 stars, 2 forks, 4 open issues from the heartbeat, snapshot inserted (event 1000)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 2 repos, snapshots: 1 inserted, 0 refreshed; skipped: 1 without events, 0 unavailable; GH API calls: 0",
        );
        // the snapshot hangs off the newest event of the repository, dup_* copy the event's columns
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![repo_stats_row(
                REPO_ID,
                REPO,
                77,
                [5, 2, 4],
                ("1000", 11, "2020-02-01T10:00:00Z"),
                REPO
            )]
        );
        // no REST call at all: the counters were already in the heartbeat
        let reqs = s.requests();
        assert!(
            reqs.iter().all(|r| r.starts_with("POST /graphql")),
            "{reqs:?}"
        );
        assert_eq!(s.graphql_bodies().len(), 1);
    });
}

#[test]
fn repo_stats_refreshes_the_same_anchor_and_follows_renames() {
    let sides = check(
        Case::new("rs_twice", Pass::RepoStats)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .runs(2)
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![
                        Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, REPO)
                            .stars(5)
                            .owner(77))])),
                        // second run: GitHub reports the repository under a new name with one more star
                        Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, "neworg/repo")
                            .stars(6)
                            .owner(78))])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo stats: org/repo: 5 stars, 2 forks, 4 open issues from the heartbeat, snapshot inserted (event 1000)",
        );
        s.expect_line(1, "org/repo: renamed to neworg/repo on GitHub");
        // the pass works under the current name; no event under it yet: the anchor is the newest event
        // of the repository under any name
        s.expect_line(
            1,
            "ghapi2db repo stats: neworg/repo: 6 stars, 2 forks, 4 open issues from the heartbeat, snapshot refreshed (event 1000)",
        );
        s.expect_line(
            1,
            "ghapi2db repo stats: processed 1 repos, snapshots: 0 inserted, 1 refreshed; skipped: 0 without events, 0 unavailable; GH API calls: 0",
        );
        // still one row: (id, event_id) is the key, name/full_name follow GitHub, dup_repo_name stays the one the
        // row was inserted with (the upsert refreshes the counters only)
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![repo_stats_row(
                REPO_ID,
                "neworg/repo",
                78,
                [6, 2, 4],
                ("1000", 11, "2020-02-01T10:00:00Z"),
                REPO
            )]
        );
    });
}

#[test]
fn repo_stats_upgrades_the_counters_less_gha_rows() {
    let sides = check(
        Case::new("rs_stub", Pass::RepoStats)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            // what GH Archive writes since 2024-09: the PR event's base repository object without counters
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(500, 1000, '', '', 0, '0001-01-01 00:00:00', 0, 0, 0, 0, 11, 500, 'org/repo', '2020-02-01 10:00:00');")
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, REPO).stars(5).owner(77))]))],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo stats: org/repo: 5 stars, 2 forks, 4 open issues from the heartbeat, snapshot refreshed (event 1000)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 1 repos, snapshots: 0 inserted, 1 refreshed; skipped: 0 without events, 0 unavailable; GH API calls: 0",
        );
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![repo_stats_row(
                REPO_ID,
                REPO,
                77,
                [5, 2, 4],
                ("1000", 11, "2020-02-01T10:00:00Z"),
                REPO
            )]
        );
    });
}

#[test]
fn repo_stats_anchor_is_the_newest_event_under_any_name() {
    let sides = check(
        Case::new("rs_anchor", Pass::RepoStats)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            // org/repo: an artificial (restored) event newer than the native one
            .seed(&seed_event(
                ARTIFICIAL_BASE + 5,
                "ForkEvent",
                REPO,
                REPO_ID,
                (12, "bob"),
                "2020-03-01T10:00:00Z",
            ))
            // org/renamed (id 600): tracked under its new name only, events still under the old one
            .seed(&seed_repo(600, "org/renamed", None))
            .seed(&seed_event(
                2001,
                "PushEvent",
                "org/oldname",
                600,
                (12, "bob"),
                "2020-04-01T10:00:00Z",
            ))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(600, "org/renamed").stars(1).owner(77)),
                        Ok(HbNode::new(REPO_ID, REPO).stars(5).owner(77)),
                    ]))],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, SCOPE_TWO);
        s.expect_line(
            0,
            &format!("ghapi2db repo stats: org/repo: 5 stars, 2 forks, 4 open issues from the heartbeat, snapshot inserted (event {})", ARTIFICIAL_BASE + 5),
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: org/renamed: 1 stars, 2 forks, 4 open issues from the heartbeat, snapshot inserted (event 2001)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 2 repos, snapshots: 2 inserted, 0 refreshed; skipped: 0 without events, 0 unavailable; GH API calls: 0",
        );
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![
                repo_stats_row(
                    REPO_ID,
                    REPO,
                    77,
                    [5, 2, 4],
                    (
                        &(ARTIFICIAL_BASE + 5).to_string(),
                        12,
                        "2020-03-01T10:00:00Z"
                    ),
                    REPO
                ),
                repo_stats_row(
                    600,
                    "org/renamed",
                    77,
                    [1, 2, 4],
                    ("2001", 12, "2020-04-01T10:00:00Z"),
                    "org/renamed"
                ),
            ]
        );
    });
}

#[test]
fn repo_stats_single_repo_mode_asks_the_api() {
    let sides = check(
        Case::new("rs_repo", Pass::RepoStats)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .env("REPO", REPO)
            .seed(&seed_repo(501, "org/other", None))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo", &repo_json(REPO_ID, REPO, 77, [9, 4, 6]));
            }),
    );
    both(&sides, |s| {
        // REPO bypasses the heartbeat: the whole scope is listed, one repository processed
        s.expect_line(0, "ghapi2db repo stats: processing 2 repos");
        s.expect_no_prefix(0, "ghapi2db heartbeat:");
        s.expect_line(
            0,
            "ghapi2db repo stats: org/repo: 9 stars, 4 forks, 6 open issues from the API, snapshot inserted (event 1000)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 1 repos, snapshots: 1 inserted, 0 refreshed; skipped: 0 without events, 0 unavailable; GH API calls: 1",
        );
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![repo_stats_row(
                REPO_ID,
                REPO,
                77,
                [9, 4, 6],
                ("1000", 11, "2020-02-01T10:00:00Z"),
                REPO
            )]
        );
        let reqs = s.requests();
        assert!(
            reqs.contains(&format!(
                "GET /repos/org/repo accept={REPO_GET_ACCEPT} auth=tok1"
            )),
            "{reqs:?}"
        );
        assert!(s.graphql_bodies().is_empty());
    });
}

#[test]
fn repo_stats_legacy_scope_asks_the_api_and_checks_the_id() {
    let sides = check(
        Case::new("rs_legacy", Pass::RepoStats)
            .unordered()
            // Go lists the unique repos in map order (the port sorts them)
            .loose("Unique repos: ")
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/gone", None))
            .seed(&seed_event(
                1001,
                "PushEvent",
                "org/gone",
                501,
                (12, "bob"),
                "2020-02-02T10:00:00Z",
            ))
            .seed(&seed_repo(502, "org/fine", None))
            .seed(&seed_event(
                1002,
                "PushEvent",
                "org/fine",
                502,
                (12, "bob"),
                "2020-02-03T10:00:00Z",
            ))
            .setup(|gh| {
                // org/repo resolves to another repository id than the tracked one
                gh.get_ok("/repos/org/repo", &repo_json(999, REPO, 77, [9, 4, 6]));
                gh.get_ok(
                    "/repos/org/fine",
                    &repo_json(502, "org/fine", 77, [3, 1, 2]),
                );
                // org/gone: 404
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db repo stats: processing 3 repos");
        s.expect_line(
            0,
            "WARNING: ghapi2db repo stats: org/repo: resolves to org/repo (id 999) which is not tracked, skipping",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: org/fine: 3 stars, 1 forks, 2 open issues from the API, snapshot inserted (event 1002)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 3 repos, snapshots: 1 inserted, 0 refreshed; skipped: 0 without events, 2 unavailable; GH API calls: 3",
        );
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![repo_stats_row(
                502,
                "org/fine",
                77,
                [3, 1, 2],
                ("1002", 12, "2020-02-03T10:00:00Z"),
                "org/fine"
            )]
        );
        let reqs = s.requests();
        for repo in ["repo", "gone", "fine"] {
            assert!(
                reqs.contains(&format!(
                    "GET /repos/org/{repo} accept={REPO_GET_ACCEPT} auth=tok1"
                )),
                "{reqs:?}"
            );
        }
    });
}

#[test]
fn repo_stats_unknown_heartbeat_falls_back_to_the_api() {
    let sides = check(
        Case::new("rs_unknown", Pass::RepoStats)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                // the heartbeat query fails on every token: the repository is unknown, processed in every pass
                gql_route(gh, vec![Scripted::raw(502, "text/html", "bad gateway")]);
                gh.get_ok("/repos/org/repo", &repo_json(REPO_ID, REPO, 77, [9, 4, 6]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                1,
                1,
                "0 found, 0 not found, 0 moved, 1 unknown, 0 archived",
                [0, 0, 0, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processing 1 repos (heartbeat: 0 skipped)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: org/repo: 9 stars, 4 forks, 6 open issues from the API, snapshot inserted (event 1000)",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processed 1 repos, snapshots: 1 inserted, 0 refreshed; skipped: 0 without events, 0 unavailable; GH API calls: 1",
        );
        assert_eq!(
            s.query(REPO_STATS_COLS),
            vec![repo_stats_row(
                REPO_ID,
                REPO,
                77,
                [9, 4, 6],
                ("1000", 11, "2020-02-01T10:00:00Z"),
                REPO
            )]
        );
    });
}

#[test]
fn scope_stars_gate_ignores_the_counters_less_gha_rows() {
    let sides = check(
        Case::new("sc_stars_stub", Pass::Stars)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            // a real snapshot with 5 stars…
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(500, 900, 'repo', 'org/repo', 1, '2010-02-01 00:00:00', 5, 0, 0, 0, 11, 500, 'org/repo', '2010-02-01 00:00:00');")
            // …followed by the counters-less row GH Archive writes with a newer PR event
            .seed("insert into gha_forkees(id, event_id, name, full_name, owner_id, updated_at, stargazers_count, forks, open_issues, watchers, dup_actor_id, dup_repo_id, dup_repo_name, dup_created_at) values(500, 1000, '', '', 0, '0001-01-01 00:00:00', 0, 0, 0, 0, 11, 500, 'org/repo', '2020-02-01 10:00:00');")
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, REPO).stars(5))]))],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                1,
                1,
                "1 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 0, 0, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: org/repo: skipped by heartbeat (no star changes since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db stars restore: processing 0 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        assert_eq!(s.graphql_bodies().len(), 1);
    });
}

// ---------------------------------------------------------------------------
// Scenarios: repository events feed (`ghapi2db repo events`, GH Archive gap
// filler): `GET /repos/{owner}/{repo}/events` objects written with the
// gha2db writer under their native ids.
// ---------------------------------------------------------------------------

fn feed_path(repo: &str) -> String {
    format!("/repos/{repo}/events")
}

/// The `Link`-header base of the feed pages (`page=N` is appended).
fn feed_base(repo: &str) -> String {
    format!("{}?per_page=100", feed_path(repo))
}

/// The route of feed page `page` (query parameters are matched as a set).
fn feed_page_path(repo: &str, page: i64) -> String {
    format!("{}?per_page=100&page={page}", feed_path(repo))
}

fn actor_json(actor: (i64, &str)) -> Value {
    json!({
        "id": actor.0,
        "login": actor.1,
        "display_login": actor.1,
        "gravatar_id": "",
        "url": format!("https://api.github.com/users/{}", actor.1),
        "avatar_url": format!("https://avatars.githubusercontent.com/u/{}?", actor.0)
    })
}

/// One events-feed element (the GH Archive event shape).
fn feed_event(
    id: i64,
    e_type: &str,
    repo: (i64, &str),
    actor: (i64, &str),
    created_at: &str,
    payload: Value,
) -> Value {
    json!({
        "id": id.to_string(),
        "type": e_type,
        "actor": actor_json(actor),
        "repo": {
            "id": repo.0,
            "name": repo.1,
            "url": format!("https://api.github.com/repos/{}", repo.1)
        },
        "payload": payload,
        "public": true,
        "created_at": created_at,
        "org": {
            "id": ORG_ID,
            "login": "org",
            "gravatar_id": "",
            "url": "https://api.github.com/orgs/org",
            "avatar_url": "https://avatars.githubusercontent.com/u/1?"
        }
    })
}

/// A full issue object of the feed (`IssuesEvent`/`IssueCommentEvent`).
fn feed_issue(
    number: i64,
    id: i64,
    user: (i64, &str),
    title: &str,
    body: &str,
    created_at: &str,
) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/issues/{number}"),
        "repository_url": format!("https://api.github.com/repos/{REPO}"),
        "id": id,
        "node_id": format!("I_{id}"),
        "number": number,
        "title": title,
        "user": {"login": user.1, "id": user.0, "type": "User", "site_admin": false},
        "labels": [{"id": 4001, "node_id": "L_4001", "name": "kind/bug", "color": "d73a4a", "default": true, "description": "Something isn't working"}],
        "state": "open",
        "locked": false,
        "assignee": null,
        "assignees": [],
        "milestone": null,
        "comments": 0,
        "created_at": created_at,
        "updated_at": created_at,
        "closed_at": null,
        "author_association": "MEMBER",
        "body": body
    })
}

/// A repository object of the feed (`ForkEvent` forkee, PR base/head repo).
fn feed_repo_object(id: i64, full_name: &str, owner: (i64, &str), created_at: &str) -> Value {
    let name = full_name.split('/').nth(1).unwrap_or(full_name);
    json!({
        "id": id,
        "node_id": format!("R_{id}"),
        "name": name,
        "full_name": full_name,
        "private": false,
        "owner": {"login": owner.1, "id": owner.0, "type": "User", "site_admin": false},
        "html_url": format!("https://github.com/{full_name}"),
        "description": "A fork",
        "fork": true,
        "url": format!("https://api.github.com/repos/{full_name}"),
        "created_at": created_at,
        "updated_at": created_at,
        "pushed_at": created_at,
        "homepage": null,
        "size": 12,
        "stargazers_count": 0,
        "watchers_count": 0,
        "language": "Go",
        "has_issues": false,
        "has_projects": true,
        "has_downloads": true,
        "has_wiki": true,
        "has_pages": false,
        "forks_count": 0,
        "mirror_url": null,
        "archived": false,
        "disabled": false,
        "open_issues_count": 0,
        "license": null,
        "forks": 0,
        "open_issues": 0,
        "watchers": 0,
        "default_branch": "main",
        "public": true
    })
}

/// A PR branch object (`base`/`head`) of a feed PR stub.
fn feed_pr_branch(
    label: &str,
    ref_: &str,
    sha: &str,
    user: (i64, &str),
    repo: Option<Value>,
) -> Value {
    json!({
        "label": label,
        "ref": ref_,
        "sha": sha,
        "user": {"login": user.1, "id": user.0, "type": "User", "site_admin": false},
        "repo": repo
    })
}

/// The 5-field pull request stub the events feed carries since 2024.
fn feed_pr_stub(id: i64, number: i64) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/pulls/{number}"),
        "id": id,
        "number": number,
        "head": feed_pr_branch("carol:fix", "fix", "1111111111111111111111111111111111111111", (13, "carol"),
            Some(feed_repo_object(700, "carol/repo", (13, "carol"), "2020-04-01T00:00:00Z"))),
        "base": feed_pr_branch("org:main", "main", "2222222222222222222222222222222222222222", (11, "alice"),
            Some(feed_repo_object(REPO_ID, REPO, (ORG_ID, "org"), "2020-01-01T00:00:00Z")))
    })
}

/// A mixed page of six feed events, newest first (the `IssuesEvent` opens
/// issue 1, the comment is on it, PR 2 is a stub, the push has no commits).
fn feed_mixed_page() -> Value {
    let issue = feed_issue(
        1,
        8001,
        (11, "alice"),
        "Feed issue",
        "Found in the feed",
        "2020-05-03T09:00:00Z",
    );
    json!([
        feed_event(
            9000006,
            "ForkEvent",
            (REPO_ID, REPO),
            (13, "carol"),
            "2020-05-03T10:05:00Z",
            json!({
                "forkee": feed_repo_object(700, "carol/repo", (13, "carol"), "2020-05-03T10:05:00Z")
            })
        ),
        feed_event(
            9000005,
            "PushEvent",
            (REPO_ID, REPO),
            (11, "alice"),
            "2020-05-03T10:04:00Z",
            json!({
                "repository_id": REPO_ID,
                "push_id": 20000000005i64,
                "ref": "refs/heads/main",
                "head": "3333333333333333333333333333333333333333",
                "before": "2222222222222222222222222222222222222222"
            })
        ),
        feed_event(
            9000004,
            "WatchEvent",
            (REPO_ID, REPO),
            (12, "bob"),
            "2020-05-03T10:03:00Z",
            json!({"action": "started"})
        ),
        feed_event(
            9000003,
            "PullRequestEvent",
            (REPO_ID, REPO),
            (13, "carol"),
            "2020-05-03T10:02:00Z",
            json!({
                "action": "opened",
                "number": 2,
                "pull_request": feed_pr_stub(8102, 2)
            })
        ),
        feed_event(
            9000002,
            "IssueCommentEvent",
            (REPO_ID, REPO),
            (12, "bob"),
            "2020-05-03T10:01:00Z",
            json!({
                "action": "created",
                "issue": issue,
                "comment": {
                    "url": format!("https://api.github.com/repos/{REPO}/issues/comments/90101"),
                    "id": 90101,
                    "node_id": "IC_90101",
                    "user": {"login": "bob", "id": 12, "type": "User", "site_admin": false},
                    "created_at": "2020-05-03T10:01:00Z",
                    "updated_at": "2020-05-03T10:01:00Z",
                    "author_association": "CONTRIBUTOR",
                    "body": "Seen in the feed"
                }
            })
        ),
        feed_event(
            9000001,
            "IssuesEvent",
            (REPO_ID, REPO),
            (11, "alice"),
            "2020-05-03T09:00:00Z",
            json!({
                "action": "opened",
                "issue": issue
            })
        ),
    ])
}

/// `n` `WatchEvent`s with consecutive ids from `first_id`, one minute apart
/// going back from `newest` (`"YYYY-MM-DDTHH:MM:SSZ"`); the last one gets
/// `oldest` when given.
fn feed_watch_events(
    repo: (i64, &str),
    first_id: i64,
    n: i64,
    newest: &str,
    oldest: Option<&str>,
) -> Value {
    let base = chrono::DateTime::parse_from_rfc3339(newest).unwrap();
    let evs: Vec<Value> = (0..n)
        .map(|i| {
            let ts = match oldest {
                Some(o) if i == n - 1 => o.to_string(),
                _ => (base - chrono::Duration::minutes(i))
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            };
            feed_event(
                first_id + i,
                "WatchEvent",
                repo,
                (12, "bob"),
                &ts,
                json!({"action": "started"}),
            )
        })
        .collect();
    json!(evs)
}

const FEED_MIXED_SUMMARY: &str =
    "ghapi2db repo events: processed 1 repos, 1 pages, checked 6, restored 6";
const FEED_MIXED_TYPES: &str = "ghapi2db repo events: restored events by type: ForkEvent 1, IssueCommentEvent 1, IssuesEvent 1, PullRequestEvent 1, PushEvent 1, WatchEvent 1";

#[test]
fn repo_events_feed_is_written_with_native_ids() {
    let sides = check(
        Case::new("fe_basic", Pass::RepoEvents)
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                // no `Link: next` header: the single page is the whole feed
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: processing 1 repos, recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: restored IssuesEvent 9000001 (2020-05-03 09:00:00 +0000 UTC)",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: restored PushEvent 9000005 (2020-05-03 10:04:00 +0000 UTC)",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: page 1: 6 events, oldest 2020-05-03 09:00:00 +0000 UTC, restored so far 6",
        );
        s.expect_line(0, FEED_MIXED_SUMMARY);
        s.expect_line(0, FEED_MIXED_TYPES);
        // native ids, actors, times: exactly what GH Archive would have stored
        assert_eq!(
            s.query("select id, type, actor_id, dup_actor_login, created_at::text from gha_events where id > 1000 order by id"),
            vec![
                vec!["9000001".to_string(), "IssuesEvent".to_string(), "11".to_string(), "alice".to_string(), "2020-05-03 09:00:00".to_string()],
                vec!["9000002".to_string(), "IssueCommentEvent".to_string(), "12".to_string(), "bob".to_string(), "2020-05-03 10:01:00".to_string()],
                vec!["9000003".to_string(), "PullRequestEvent".to_string(), "13".to_string(), "carol".to_string(), "2020-05-03 10:02:00".to_string()],
                vec!["9000004".to_string(), "WatchEvent".to_string(), "12".to_string(), "bob".to_string(), "2020-05-03 10:03:00".to_string()],
                vec!["9000005".to_string(), "PushEvent".to_string(), "11".to_string(), "alice".to_string(), "2020-05-03 10:04:00".to_string()],
                vec!["9000006".to_string(), "ForkEvent".to_string(), "13".to_string(), "carol".to_string(), "2020-05-03 10:05:00".to_string()],
            ]
        );
        // payload tables: the issue (twice: opened + commented), its label, the comment,
        // the PR stub, the fork's forkee, the push without commits, the new actor
        assert_eq!(
            s.query("select event_id, number, title, state from gha_issues order by event_id"),
            vec![
                vec![
                    "9000001".to_string(),
                    "1".to_string(),
                    "Feed issue".to_string(),
                    "open".to_string()
                ],
                vec![
                    "9000002".to_string(),
                    "1".to_string(),
                    "Feed issue".to_string(),
                    "open".to_string()
                ],
            ]
        );
        assert_eq!(
            s.column("select label_id::text from gha_issues_labels where event_id = 9000001"),
            vec!["4001".to_string()]
        );
        assert_eq!(
            s.query("select id, event_id, body, dup_type from gha_comments"),
            vec![vec![
                "90101".to_string(),
                "9000002".to_string(),
                "Seen in the feed".to_string(),
                "IssueCommentEvent".to_string()
            ]]
        );
        assert_eq!(
            s.query("select id, event_id, number, base_sha, head_sha from gha_pull_requests"),
            vec![vec![
                "8102".to_string(),
                "9000003".to_string(),
                "2".to_string(),
                "2222222222222222222222222222222222222222".to_string(),
                "1111111111111111111111111111111111111111".to_string()
            ]]
        );
        assert_eq!(
            s.query("select id, event_id, full_name from gha_forkees order by event_id, id"),
            vec![
                vec![REPO_ID.to_string(), "9000003".to_string(), REPO.to_string()],
                vec![
                    "700".to_string(),
                    "9000003".to_string(),
                    "carol/repo".to_string()
                ],
                vec![
                    "700".to_string(),
                    "9000006".to_string(),
                    "carol/repo".to_string()
                ],
            ]
        );
        assert_eq!(
            s.query(
                "select push_id, ref, head, size::text from gha_payloads where event_id = 9000005"
            ),
            vec![vec![
                "20000000005".to_string(),
                "refs/heads/main".to_string(),
                "3333333333333333333333333333333333333333".to_string(),
                "<nil>".to_string()
            ]]
        );
        assert_eq!(s.count("select count(*) from gha_commits"), 0);
        assert_eq!(
            s.column("select login from gha_actors where id = 13"),
            vec!["carol".to_string()]
        );
        // one page, no more requests than the feed itself
        assert_eq!(
            api_requests(s),
            vec![format!(
                "GET /repos/org/repo/events?page=1&per_page=100 accept={V3_ACCEPT} auth=tok1"
            )]
        );
        assert_polled_once(s, "tok1");
    });
}

#[test]
fn repo_events_existing_ids_are_skipped_and_collisions_logged() {
    let sides = check(
        Case::new("fe_twice", Pass::RepoEvents)
            .runs(2)
            // the base seed's event 1000 (IssuesEvent, 2020-02-01) shows up in the
            // feed as something else: an id collision, the feed copy is skipped
            .setup(|gh| {
                let mut page = feed_mixed_page();
                page.as_array_mut().unwrap().push(feed_event(
                    1000,
                    "WatchEvent",
                    (REPO_ID, REPO),
                    (12, "bob"),
                    "2020-05-03T08:00:00Z",
                    json!({"action": "started"}),
                ));
                gh.get_ok(&feed_page_path(REPO, 1), &page);
            }),
    );
    both(&sides, |s| {
        for i in 0..2 {
            s.expect_line(
                i,
                "event id collision: id 1000 already exists as (IssuesEvent, org/repo, 2020-02-01 10:00:00 +0000 +0000), new event (WatchEvent, org/repo, 2020-05-03 08:00:00 +0000 UTC) skipped",
            );
        }
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 7, restored 6",
        );
        s.expect_line(0, FEED_MIXED_TYPES);
        // the second run finds every feed event already stored
        s.expect_line(
            1,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 7, restored 0",
        );
        s.expect_no_prefix(1, "ghapi2db repo events: restored events by type: ");
        assert_eq!(s.count("select count(*) from gha_events"), 7);
        assert_eq!(s.count("select count(*) from gha_comments"), 1);
        assert_eq!(
            s.query("select type, created_at::text from gha_events where id = 1000"),
            vec![vec![
                "IssuesEvent".to_string(),
                "2020-02-01 10:00:00".to_string()
            ]]
        );
    });
}

#[test]
fn repo_events_paging_follows_the_link_header_and_caps_at_three_pages() {
    let sides = check(
        Case::new("fe_paging", Pass::RepoEvents)
            .env("GHA2DB_DEBUG", "1")
            // two repos in the legacy scope: Go walks a map (order-free output)
            .unordered()
            .loose("Unique repos: ")
            .seed(&seed_repo(501, "org/busy", None))
            .seed(&seed_event(
                1001,
                "IssuesEvent",
                "org/busy",
                501,
                (11, "alice"),
                "2020-02-01T10:00:00Z",
            ))
            .setup(|gh| {
                // org/repo mirrors the live feed: GitHub filters events after paginating (the
                // "full" pages hold 96/94/84 events) and orders by id, so an event from 2010
                // sits in the middle of page 2 while page 3 is recent again — every page
                // `Link: next` announces is fetched, nothing else stops the paging
                gh.get(
                    &feed_page_path(REPO, 1),
                    vec![Scripted::ok(&feed_watch_events(
                        (REPO_ID, REPO),
                        9100001,
                        96,
                        "2020-05-03T10:00:00Z",
                        None,
                    ))
                    .paged(&feed_base(REPO), 1, 3)],
                );
                gh.get(
                    &feed_page_path(REPO, 2),
                    vec![Scripted::ok(&feed_watch_events(
                        (REPO_ID, REPO),
                        9100101,
                        94,
                        "2020-05-02T10:00:00Z",
                        Some(OLD),
                    ))
                    .paged(&feed_base(REPO), 2, 3)],
                );
                gh.get(
                    &feed_page_path(REPO, 3),
                    vec![Scripted::ok(&feed_watch_events(
                        (REPO_ID, REPO),
                        9100201,
                        84,
                        "2020-05-03T09:00:00Z",
                        None,
                    ))
                    .paged(&feed_base(REPO), 3, 3)],
                );
                // org/busy: every page is full, GitHub announces 4 → stop after 3
                for page in 1..=4 {
                    gh.get(
                        &feed_page_path("org/busy", page),
                        vec![Scripted::ok(&feed_watch_events(
                            (501, "org/busy"),
                            9200001 + (page - 1) * 100,
                            100,
                            &format!("2020-05-0{}T10:00:00Z", 5 - page),
                            None,
                        ))
                        .paged(&feed_base("org/busy"), page, 4)],
                    );
                }
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: page 1: 96 events, oldest 2020-05-03 08:25:00 +0000 UTC, restored so far 96",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: page 2: 94 events, oldest 2010-01-01 00:00:00 +0000 UTC, restored so far 190",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: page 3: 84 events, oldest 2020-05-03 07:37:00 +0000 UTC, restored so far 274",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/busy: page 3: 100 events, oldest 2020-05-02 08:21:00 +0000 UTC, restored so far 300",
        );
        // the old event (2010) is written too: everything the fetched pages hold is kept
        s.expect_line(
            0,
            "ghapi2db repo events: processed 2 repos, 6 pages, checked 574, restored 574",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: restored events by type: WatchEvent 574",
        );
        let reqs = s.requests();
        for page in 1..=3 {
            assert!(
                reqs.iter().any(|r| {
                    r.starts_with(&format!("GET /repos/org/repo/events?page={page}&"))
                }),
                "{reqs:?}"
            );
            assert!(
                reqs.iter().any(|r| {
                    r.starts_with(&format!("GET /repos/org/busy/events?page={page}&"))
                }),
                "{reqs:?}"
            );
        }
        assert!(
            !reqs
                .iter()
                .any(|r| r.starts_with("GET /repos/org/busy/events?page=4")),
            "{reqs:?}"
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id = 9100194"),
            1
        );
        assert_eq!(
            s.count("select count(*) from gha_events where type = 'WatchEvent'"),
            574
        );
    });
}

#[test]
fn repo_events_untracked_feeds_and_missing_repos_are_skipped() {
    let sides = check(
        Case::new("fe_untracked", Pass::RepoEvents)
            .seed(&seed_repo(501, "org/gone", None))
            .seed(&seed_event(
                1001,
                "IssuesEvent",
                "org/gone",
                501,
                (11, "alice"),
                "2020-02-01T10:00:00Z",
            ))
            .setup(|gh| {
                // `org/repo` now redirects to another repository: its feed carries id 999
                gh.get_ok(
                    &feed_page_path(REPO, 1),
                    &json!([feed_event(
                        9000011,
                        "WatchEvent",
                        (999, "other/repo"),
                        (12, "bob"),
                        "2020-05-03T10:00:00Z",
                        json!({"action": "started"})
                    )]),
                );
                gh.get(&feed_page_path("org/gone", 1), vec![Scripted::not_found()]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "WARNING: ghapi2db repo events: org/repo: the feed belongs to other/repo (id 999) which is not tracked, skipping",
        );
        // 404: silently skipped (no page counted)
        s.expect_line(
            0,
            "ghapi2db repo events: processed 2 repos, 1 pages, checked 0, restored 0",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 2);
        assert_eq!(s.count("select count(*) from gha_repos where id = 999"), 0);
    });
}

#[test]
fn repo_events_without_a_repository_object_are_attributed_to_the_feed() {
    let sides = check(
        Case::new("fe_norepo", Pass::RepoEvents)
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                // GitHub blanks `repo` for a fork into a private repository (seen live on
                // kubernetes-sigs/aws-load-balancer-controller); the event stays this
                // repository's, the rest of the page is processed as usual
                let mut fork = feed_event(
                    9000012,
                    "ForkEvent",
                    (REPO_ID, REPO),
                    (13, "carol"),
                    "2020-05-03T10:06:00Z",
                    json!({
                        "action": "forked",
                        "forkee": feed_repo_object(701, "carol/repo-private", (13, "carol"), "2020-05-03T10:06:00Z")
                    }),
                );
                fork["repo"] = json!({});
                let mut page = json!([fork]);
                page.as_array_mut()
                    .unwrap()
                    .extend(feed_mixed_page().as_array().unwrap().iter().cloned());
                gh.get_ok(&feed_page_path(REPO, 1), &page);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: ForkEvent 9000012 has no repository object, attributed to the feed's repository",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: restored ForkEvent 9000012 (2020-05-03 10:06:00 +0000 UTC)",
        );
        s.expect_no_prefix(0, "WARNING: ghapi2db repo events: ");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 7, restored 7",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: restored events by type: ForkEvent 2, IssueCommentEvent 1, IssuesEvent 1, PullRequestEvent 1, PushEvent 1, WatchEvent 1",
        );
        assert_eq!(
            s.query(
                "select repo_id::text, dup_repo_name, dup_actor_login from gha_events where id = 9000012"
            ),
            vec![vec![
                REPO_ID.to_string(),
                REPO.to_string(),
                "carol".to_string()
            ]]
        );
        assert_eq!(
            s.query("select id::text, full_name from gha_forkees where event_id = 9000012"),
            vec![vec!["701".to_string(), "carol/repo-private".to_string()]]
        );
        assert_eq!(
            s.count("select count(*) from gha_events where repo_id = 0"),
            0
        );
    });
}

#[test]
fn repo_events_single_repo_mode_and_hidden_actors() {
    let sides = check(
        Case::new("fe_single", Pass::RepoEvents)
            .env("REPO", REPO)
            .hide(&format!("sha1\n{ALICE_SHA1}\n"))
            .seed(&seed_repo(501, "org/other", None))
            .seed(&seed_event(
                1001,
                "IssuesEvent",
                "org/other",
                501,
                (11, "alice"),
                "2020-02-01T10:00:00Z",
            ))
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
                gh.get_ok(&feed_page_path("org/other", 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, FEED_MIXED_SUMMARY);
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/other/")),
            "{reqs:?}"
        );
        // GDPR: alice is anonymised in every written row, bob and carol are not
        assert_eq!(
            s.column(
                "select distinct dup_actor_login from gha_events where id >= 9000000 order by 1"
            ),
            vec![
                format!("anon-{ALICE_SHA1}"),
                "bob".to_string(),
                "carol".to_string()
            ]
        );
        assert_eq!(
            s.column("select dup_user_login from gha_issues where event_id = 9000001"),
            vec![format!("anon-{ALICE_SHA1}")]
        );
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_actors where login = 'anon-{ALICE_SHA1}'"
            )),
            1
        );
    });
}

#[test]
fn repo_events_honour_the_gha2db_actor_filters() {
    let sides = check(
        Case::new("fe_actors", Pass::RepoEvents)
            .env("GHA2DB_ACTORS_FILTER", "1")
            .env("GHA2DB_ACTORS_FORBID", "^bob$")
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        // bob's comment and star are checked (they count for the page's age) but not written
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 6, restored 4",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: restored events by type: ForkEvent 1, IssuesEvent 1, PullRequestEvent 1, PushEvent 1",
        );
        assert_eq!(
            s.column("select id::text from gha_events where id >= 9000000 order by id"),
            vec![
                "9000001".to_string(),
                "9000003".to_string(),
                "9000005".to_string(),
                "9000006".to_string()
            ]
        );
        assert_eq!(s.count("select count(*) from gha_comments"), 0);
        assert_eq!(
            s.count("select count(*) from gha_actors where login = 'bob'"),
            1
        );
    });
}

/// Project mode yaml: `test` (the harness' `GHA2DB_PROJECT`) owns the side's
/// database with the given `command_line` (and extra yaml lines); a second
/// project owns the repositories that moved away.
fn feed_filter_yaml(command_line: &str, extra: &str) -> String {
    format!(
        "---\nprojects:\n  test:\n    name: Test\n    psql_db: {{db}}\n    command_line: {command_line}\n{extra}    order: 1\n  moved:\n    name: Moved\n    psql_db: otherdb\n    command_line: ['moved']\n    order: 2\n"
    )
}

const FEED_FILTER_LINE: &str = "ghapi2db repo events: filter: project 'test': 1 org(s), any repo, 0 excluded repo(s), exact false, actors filter false";

/// The feed pass writes native events like gha2db does, so it applies the
/// project's org/repo rules (bug 75): the feeds of the repositories the
/// project's gha2db would never ingest (a repository renamed into another
/// organization keeps its id in gha_repos) are not fetched, and events of
/// such repositories found in another feed are not written.
#[test]
fn repo_events_apply_the_project_org_repo_rules() {
    let sides = check(
        Case::new("fe_filter", Pass::RepoEvents)
            .env("GHA2DB_DEBUG", "1")
            // two repos in the legacy scope: Go walks a map (order-free output)
            .unordered()
            .loose("Unique repos: ")
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .seed(&seed_repo(501, "moved/repo2", None))
            .seed(&seed_event(
                1001,
                "IssuesEvent",
                "moved/repo2",
                501,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ))
            .setup(|gh| {
                // org/repo's feed also carries an event recorded under the repository's
                // former name (GH Archive has it under that name too - gha2db would not
                // ingest it either)
                let mut page = feed_mixed_page();
                page.as_array_mut().unwrap().insert(
                    0,
                    feed_event(
                        9000007,
                        "WatchEvent",
                        (REPO_ID, "old/repo"),
                        (12, "bob"),
                        "2020-05-03T10:06:00Z",
                        json!({"action": "started"}),
                    ),
                );
                gh.get_ok(&feed_page_path(REPO, 1), &page);
                // moved/repo2's own feed must not be asked for at all
                gh.get_ok(
                    &feed_page_path("moved/repo2", 1),
                    &feed_watch_events(
                        (501, "moved/repo2"),
                        9300001,
                        3,
                        "2020-05-03T10:00:00Z",
                        None,
                    ),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, FEED_FILTER_LINE);
        s.expect_line(
            0,
            "ghapi2db repo events: moved/repo2: outside project 'test' org/repo rules, skipping the feed",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: WatchEvent 9000007 by bob is outside project 'test' org/repo/actor rules, skipping",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: page 1: 7 events, oldest 2020-05-03 09:00:00 +0000 UTC, restored so far 6",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processed 2 repos, 1 pages, checked 7, restored 6",
        );
        s.expect_line(0, FEED_MIXED_TYPES);
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 1 repo(s) and 1 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(
            s.column("select id::text from gha_events where id >= 9000000 order by id"),
            vec![
                "9000001".to_string(),
                "9000002".to_string(),
                "9000003".to_string(),
                "9000004".to_string(),
                "9000005".to_string(),
                "9000006".to_string()
            ]
        );
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/moved/repo2/")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/repo/events?page=1&")),
            "{reqs:?}"
        );
    });
}

/// `GHA2DB_EXCLUDE_ORGS` in the project's `env`: the feed of a repository of
/// an excluded owner is not fetched although the project's rules list that
/// organization, and an event recorded under a name of an excluded owner
/// found in another feed is not written.
#[test]
fn repo_events_apply_the_project_exclude_orgs() {
    let sides = check(
        Case::new("fe_filter_orgs", Pass::RepoEvents)
            .env("GHA2DB_DEBUG", "1")
            // two repos in the legacy scope: Go walks a map (order-free output)
            .unordered()
            .loose("Unique repos: ")
            .projects_yaml(&feed_filter_yaml(
                "['org,arch']",
                "    env:\n      GHA2DB_EXCLUDE_ORGS: arch,unknown\n",
            ))
            .seed(&seed_repo(502, "arch/repo2", None))
            .seed(&seed_event(
                1002,
                "IssuesEvent",
                "arch/repo2",
                502,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ))
            .setup(|gh| {
                // org/repo's feed also carries an event recorded under a name of the excluded owner
                let mut page = feed_mixed_page();
                page.as_array_mut().unwrap().insert(
                    0,
                    feed_event(
                        9000007,
                        "WatchEvent",
                        (REPO_ID, "arch/repo"),
                        (12, "bob"),
                        "2020-05-03T10:06:00Z",
                        json!({"action": "started"}),
                    ),
                );
                gh.get_ok(&feed_page_path(REPO, 1), &page);
                // arch/repo2's own feed must not be asked for at all
                gh.get_ok(
                    &feed_page_path("arch/repo2", 1),
                    &feed_watch_events(
                        (502, "arch/repo2"),
                        9300001,
                        3,
                        "2020-05-03T10:00:00Z",
                        None,
                    ),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: filter: project 'test': 2 org(s), any repo, 0 excluded repo(s), 2 excluded org(s), exact false, actors filter false",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: arch/repo2: outside project 'test' org/repo rules, skipping the feed",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: WatchEvent 9000007 by bob is outside project 'test' org/repo/actor rules, skipping",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processed 2 repos, 1 pages, checked 7, restored 6",
        );
        s.expect_line(0, FEED_MIXED_TYPES);
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 1 repo(s) and 1 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(
            s.column("select id::text from gha_events where id >= 9000000 order by id"),
            vec![
                "9000001".to_string(),
                "9000002".to_string(),
                "9000003".to_string(),
                "9000004".to_string(),
                "9000005".to_string(),
                "9000006".to_string()
            ]
        );
        let reqs = s.requests();
        assert!(!reqs.iter().any(|r| r.contains("/repos/arch/")), "{reqs:?}");
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/repo/events?page=1&")),
            "{reqs:?}"
        );
    });
}

/// The project's `env` (exclude list, actor rules) is applied like
/// gha2db_sync does and the `regexp:` form matches the full name; nothing is
/// filtered (and nothing said about it) when no enabled project owns the
/// database.
#[test]
fn repo_events_apply_the_project_env_and_regexp_rules() {
    // Exclude list and actor rules from the project's env: org/excluded's feed is skipped,
    // bob's comment and star are checked but not written.
    let sides = check(
        Case::new("fe_filter_env", Pass::RepoEvents)
            .unordered()
            .projects_yaml(&feed_filter_yaml(
                "['org']",
                "    env:\n      GHA2DB_EXCLUDE_REPOS: org/excluded\n      GHA2DB_ACTORS_FILTER: '1'\n      GHA2DB_ACTORS_FORBID: '^bob$'\n",
            ))
            .seed(&seed_repo(502, "org/excluded", None))
            .seed(&seed_event(
                1002,
                "IssuesEvent",
                "org/excluded",
                502,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ))
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
                gh.get_ok(
                    &feed_page_path("org/excluded", 1),
                    &feed_watch_events((502, "org/excluded"), 9300001, 3, "2020-05-03T10:00:00Z", None),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: filter: project 'test': 1 org(s), any repo, 1 excluded repo(s), exact false, actors filter true",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processed 2 repos, 1 pages, checked 6, restored 4",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: restored events by type: ForkEvent 1, IssuesEvent 1, PullRequestEvent 1, PushEvent 1",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 1 repo(s) and 2 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(s.count("select count(*) from gha_comments"), 0);
        assert_eq!(
            s.count("select count(*) from gha_events where id >= 9000000"),
            4
        );
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/excluded/")),
            "{reqs:?}"
        );
    });

    // ... unless ENV_SET says the environment was prepared already (by `devstats`).
    let sides = check(
        Case::new("fe_filter_envset", Pass::RepoEvents)
            .env("ENV_SET", "1")
            .projects_yaml(&feed_filter_yaml(
                "['org']",
                "    env:\n      GHA2DB_EXCLUDE_REPOS: org/repo\n",
            ))
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, FEED_FILTER_LINE);
        s.expect_line(0, FEED_MIXED_SUMMARY);
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 0 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
        );
    });

    // `regexp:` on the full repository name.
    let sides = check(
        Case::new("fe_filter_re", Pass::RepoEvents)
            .projects_yaml(&feed_filter_yaml(r"['regexp:^org\/(repo|x)$']", ""))
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            r"ghapi2db repo events: filter: project 'test': org regexp '^org\/(repo|x)$', any repo, 0 excluded repo(s), exact false, actors filter false",
        );
        s.expect_line(0, FEED_MIXED_SUMMARY);
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 0 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
        );
    });
    let sides = check(
        Case::new("fe_filter_remiss", Pass::RepoEvents)
            .projects_yaml(&feed_filter_yaml(r"['regexp:^org\/other$']", ""))
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 0 pages, checked 0, restored 0",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 1 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id >= 9000000"),
            0
        );
        // the filtered repository's feed is never asked for (only the rate limit poll)
        assert!(api_requests(s).is_empty(), "{:?}", s.requests());
    });

    // No enabled project owns the database (GHA2DB_PROJECT names one of another database,
    // the owner is disabled): nothing is filtered, the debug line says why.
    let sides = check(
        Case::new("fe_filter_none", Pass::RepoEvents)
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(
                "---\nprojects:\n  test:\n    psql_db: otherdb\n    command_line: ['x']\n  owner:\n    psql_db: {db}\n    disabled: true\n    command_line: ['y']\n",
            )
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: filter: none (no enabled project uses this database in ./projects.yaml)",
        );
        s.expect_line(0, FEED_MIXED_SUMMARY);
        s.expect_no_prefix(0, "ghapi2db repo events: filtered out ");
    });
    // No projects.yaml at all (local mode): the same, silently without debug.
    let sides = check(
        Case::new("fe_filter_noyaml", Pass::RepoEvents)
            .env("GHA2DB_LOCAL", "1")
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_no_prefix(0, "ghapi2db repo events: filter: ");
        s.expect_line(0, FEED_MIXED_SUMMARY);
        s.expect_no_prefix(0, "ghapi2db repo events: filtered out ");
    });
}

#[test]
fn repo_events_heartbeat_gate_skips_quiet_repos() {
    let sides = check(
        Case::new("fe_hb", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/quiet", None))
            .seed(&seed_repo(502, "org/starred", None))
            .seed(&seed_repo(503, "org/gone", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Err("NOT_FOUND"),
                        Ok(HbNode::new(501, "org/quiet").pushed(OLD).issue(OLD)),
                        Ok(HbNode::new(REPO_ID, REPO).issue(RECENT_TS)),
                        // no activity dates at all, but a star count the snapshot does not know: active
                        Ok(HbNode::new(502, "org/starred").stars(9)),
                    ]))],
                );
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
                gh.get_ok(&feed_page_path("org/starred", 1), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                4,
                1,
                "3 found, 1 not found, 0 moved, 0 unknown, 0 archived",
                [0, 1, 0, 0, 0, 1],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/quiet: skipped by heartbeat (no activity since <recent>)",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processing 2 repos (heartbeat: 2 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processed 2 repos, 2 pages, checked 6, restored 6",
        );
        s.expect_line(0, FEED_MIXED_TYPES);
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/quiet/")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/gone/")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/starred/events?")),
            "{reqs:?}"
        );
    });
}

#[test]
fn repo_events_run_the_targeted_postprocess() {
    let sides = check(
        Case::new("fe_pp", Pass::RepoEvents)
            .util_sql()
            .seed("insert into gha_texts(event_id, body, created_at, repo_id, repo_name, actor_id, actor_login, type) values(1000, 'seed', '2020-02-01 10:00:00', 500, 'org/repo', 11, 'alice', 'IssuesEvent');")
            .setup(|gh| {
                gh.get_ok(&feed_page_path(REPO, 1), &feed_mixed_page());
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, FEED_MIXED_SUMMARY);
        s.expect_line(
            0,
            "targeted postprocess executed for 6 restored event id(s)",
        );
        // texts: the issue title and body (opened + commented), the comment body
        assert_eq!(
            s.query("select event_id, body, type from gha_texts where event_id > 1000 order by event_id, body"),
            vec![
                vec!["9000001".to_string(), "Feed issue".to_string(), "IssuesEvent".to_string()],
                vec!["9000001".to_string(), "Found in the feed".to_string(), "IssuesEvent".to_string()],
                vec!["9000002".to_string(), "Feed issue".to_string(), "IssueCommentEvent".to_string()],
                vec!["9000002".to_string(), "Found in the feed".to_string(), "IssueCommentEvent".to_string()],
                vec!["9000002".to_string(), "Seen in the feed".to_string(), "IssueCommentEvent".to_string()],
            ]
        );
        // the issue-PR link table: issue 1 has no PR, PR 2 has no issue counterpart
        assert_eq!(s.count("select count(*) from gha_issues_pull_requests"), 0);
        assert_eq!(
            s.query(
                "select label_id::text, dup_label_name from gha_issues_labels where event_id = 9000001"
            ),
            vec![vec!["4001".to_string(), "kind/bug".to_string()]]
        );
    });
}

/// `feed_mixed_page` re-stamped after every native id band epoch
/// (`2020-05-03T…` → `2030-01-01T…`, payload objects included).
fn feed_mixed_page_after_epoch() -> Value {
    serde_json::from_str(
        &feed_mixed_page()
            .to_string()
            .replace("2020-05-03T", "2030-01-01T"),
    )
    .unwrap()
}

#[test]
fn repo_events_after_the_band_epoch_are_stored_banded() {
    // Feed events created after the native id band epoch are stored as
    // `raw id + band * 10^12` (band 2 = PushEvent/CreateEvent/DeleteEvent, band 1 =
    // the rest) in gha_events and every payload table, the targeted postprocess
    // selects them by the banded id, a feed id equal to an older event's raw id no
    // longer collides, the log lines keep the GitHub id, and a second run finds
    // everything already stored.
    let sides = check(
        Case::new("fe_banded", Pass::RepoEvents)
            .runs(2)
            .env("GHA2DB_DEBUG", "1")
            .util_sql()
            .seed("insert into gha_texts(event_id, body, created_at, repo_id, repo_name, actor_id, actor_login, type) values(1000, 'seed', '2020-02-01 10:00:00', 500, 'org/repo', 11, 'alice', 'IssuesEvent');")
            .setup(|gh| {
                let mut page = feed_mixed_page_after_epoch();
                // the base seed's event 1000 (IssuesEvent, 2020-02-01) reused by GitHub
                page.as_array_mut().unwrap().push(feed_event(
                    1000,
                    "WatchEvent",
                    (REPO_ID, REPO),
                    (12, "bob"),
                    "2030-01-01T08:00:00Z",
                    json!({"action": "started"}),
                ));
                gh.get_ok(&feed_page_path(REPO, 1), &page);
            }),
    );
    both(&sides, |s| {
        for i in 0..2 {
            s.expect_no_prefix(i, "event id collision");
        }
        // (the `NOW` mask swallows the 2030 stamps up to the closing paren)
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: restored IssuesEvent 9000001 (<now>",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: restored PushEvent 9000005 (<now>",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo: restored WatchEvent 1000 (<now>",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 7, restored 7",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: restored events by type: ForkEvent 1, IssueCommentEvent 1, IssuesEvent 1, PullRequestEvent 1, PushEvent 1, WatchEvent 2",
        );
        s.expect_line(
            0,
            "targeted postprocess executed for 7 restored event id(s)",
        );
        s.expect_line(
            1,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 7, restored 0",
        );
        s.expect_no_prefix(1, "ghapi2db repo events: restored events by type: ");
        // the seed's raw event 1000 and the banded feed events
        assert_eq!(
            s.query("select id, type, dup_actor_login, created_at::text from gha_events where id >= 1000 order by id"),
            vec![
                vec!["1000".to_string(), "IssuesEvent".to_string(), "alice".to_string(), "2020-02-01 10:00:00".to_string()],
                vec!["1000000001000".to_string(), "WatchEvent".to_string(), "bob".to_string(), "2030-01-01 08:00:00".to_string()],
                vec!["1000009000001".to_string(), "IssuesEvent".to_string(), "alice".to_string(), "2030-01-01 09:00:00".to_string()],
                vec!["1000009000002".to_string(), "IssueCommentEvent".to_string(), "bob".to_string(), "2030-01-01 10:01:00".to_string()],
                vec!["1000009000003".to_string(), "PullRequestEvent".to_string(), "carol".to_string(), "2030-01-01 10:02:00".to_string()],
                vec!["1000009000004".to_string(), "WatchEvent".to_string(), "bob".to_string(), "2030-01-01 10:03:00".to_string()],
                vec!["1000009000006".to_string(), "ForkEvent".to_string(), "carol".to_string(), "2030-01-01 10:05:00".to_string()],
                vec!["2000009000005".to_string(), "PushEvent".to_string(), "alice".to_string(), "2030-01-01 10:04:00".to_string()],
            ]
        );
        assert_eq!(
            s.count("select count(*) from gha_events where created_at >= '2030-01-01' and id < 1000000000000"),
            0
        );
        // payload tables follow the banded id
        assert_eq!(
            s.column("select event_id::text from gha_issues order by event_id"),
            vec!["1000009000001".to_string(), "1000009000002".to_string()]
        );
        assert_eq!(
            s.query("select id, event_id from gha_comments"),
            vec![vec!["90101".to_string(), "1000009000002".to_string()]]
        );
        assert_eq!(
            s.column("select event_id::text from gha_pull_requests"),
            vec!["1000009000003".to_string()]
        );
        assert_eq!(
            s.column("select label_id::text from gha_issues_labels where event_id = 1000009000001"),
            vec!["4001".to_string()]
        );
        assert_eq!(
            s.column("select event_id::text from gha_forkees where id = 700 order by event_id"),
            vec!["1000009000003".to_string(), "1000009000006".to_string()]
        );
        assert_eq!(
            s.query("select push_id, ref from gha_payloads where event_id = 2000009000005"),
            vec![vec![
                "20000000005".to_string(),
                "refs/heads/main".to_string()
            ]]
        );
        assert_eq!(
            s.count("select count(*) from gha_payloads where event_id >= 1000000000000"),
            7
        );
        assert_eq!(
            s.count("select count(*) from gha_payloads where event_id < 1000000000000"),
            0
        );
        // the targeted postprocess ran on the banded ids
        assert_eq!(
            s.query("select event_id, body, type from gha_texts where event_id > 1000 order by event_id, body"),
            vec![
                vec!["1000009000001".to_string(), "Feed issue".to_string(), "IssuesEvent".to_string()],
                vec!["1000009000001".to_string(), "Found in the feed".to_string(), "IssuesEvent".to_string()],
                vec!["1000009000002".to_string(), "Feed issue".to_string(), "IssueCommentEvent".to_string()],
                vec!["1000009000002".to_string(), "Found in the feed".to_string(), "IssueCommentEvent".to_string()],
                vec!["1000009000002".to_string(), "Seen in the feed".to_string(), "IssueCommentEvent".to_string()],
            ]
        );
        assert_eq!(
            s.query("select label_id::text, dup_label_name from gha_issues_labels where event_id = 1000009000001"),
            vec![vec!["4001".to_string(), "kind/bug".to_string()]]
        );
    });
}

// ---------------------------------------------------------------------------
// Issues and pull requests sweep (`ghapi2db issues prs`, P1-C)
// ---------------------------------------------------------------------------

/// Synthesized lifecycle event id bands (`ArtificialIssueIDBase`/`ArtificialPRIDBase`).
const ISSUE_BASE: i64 = ARTIFICIAL_BASE + 28_000_000_000_000;
const PR_BASE: i64 = ARTIFICIAL_BASE + 32_000_000_000_000;

const HEAD_SHA: &str = "1111111111111111111111111111111111111111";
const BASE_SHA: &str = "2222222222222222222222222222222222222222";
const MERGE_SHA: &str = "4444444444444444444444444444444444444444";

/// The listing route without the dynamic `since` (parameters are matched as a subset).
fn issues_listing_path(repo: &str) -> String {
    format!("/repos/{repo}/issues?state=all&sort=updated&direction=asc&per_page=100")
}

/// The `Link`-header base of the listing pages.
fn issues_listing_base(repo: &str) -> String {
    issues_listing_path(repo)
}

fn issues_listing_page_path(repo: &str, page: i64) -> String {
    format!("{}&page={page}", issues_listing_path(repo))
}

/// The logged listing request of page `page` (sorted parameters, `since` masked).
fn issues_listing_request(repo: &str, page: i64) -> String {
    format!(
        "GET /repos/{repo}/issues?direction=asc&page={page}&per_page=100&since=<recent>&sort=updated&state=all accept={V3_ACCEPT} auth=tok1"
    )
}

fn api_user(user: (i64, &str)) -> Value {
    json!({
        "login": user.1,
        "id": user.0,
        "node_id": format!("U_{}", user.0),
        "avatar_url": format!("https://avatars.githubusercontent.com/u/{}?v=4", user.0),
        "url": format!("https://api.github.com/users/{}", user.1),
        "type": "User",
        "site_admin": false
    })
}

/// A REST issue object (`GET /issues/{n}` and the listing elements); `pr`
/// adds the `pull_request` marker of a pull request seen as an issue.
fn api_issue(
    id: i64,
    number: i64,
    user: (i64, &str),
    title: &str,
    body: &str,
    created_at: &str,
    pr: bool,
) -> Value {
    let mut v = json!({
        "url": format!("https://api.github.com/repos/{REPO}/issues/{number}"),
        "repository_url": format!("https://api.github.com/repos/{REPO}"),
        "labels_url": format!("https://api.github.com/repos/{REPO}/issues/{number}/labels{{/name}}"),
        "comments_url": format!("https://api.github.com/repos/{REPO}/issues/{number}/comments"),
        "events_url": format!("https://api.github.com/repos/{REPO}/issues/{number}/events"),
        "html_url": format!("https://github.com/{REPO}/issues/{number}"),
        "id": id,
        "node_id": format!("I_{id}"),
        "number": number,
        "title": title,
        "user": api_user(user),
        "labels": [{"id": 4002, "node_id": "L_4002", "url": format!("https://api.github.com/repos/{REPO}/labels/area%2Fapi"), "name": "area/api", "color": "0052cc", "default": false, "description": null}],
        "state": "open",
        "locked": false,
        "assignee": null,
        "assignees": [],
        "milestone": null,
        "comments": 1,
        "created_at": created_at,
        "updated_at": created_at,
        "closed_at": null,
        "author_association": "CONTRIBUTOR",
        "active_lock_reason": null,
        "body": body,
        "closed_by": null,
        "reactions": {"url": format!("https://api.github.com/repos/{REPO}/issues/{number}/reactions"), "total_count": 0},
        "timeline_url": format!("https://api.github.com/repos/{REPO}/issues/{number}/timeline"),
        "performed_via_github_app": null,
        "state_reason": null
    });
    if pr {
        v["pull_request"] = json!({
            "url": format!("https://api.github.com/repos/{REPO}/pulls/{number}"),
            "html_url": format!("https://github.com/{REPO}/pull/{number}"),
            "diff_url": format!("https://github.com/{REPO}/pull/{number}.diff"),
            "patch_url": format!("https://github.com/{REPO}/pull/{number}.patch"),
            "merged_at": null
        });
        v["draft"] = json!(false);
    }
    v
}

/// Close an [`api_issue`] object at `closed_at` (by `closed_by` when known).
fn api_issue_closed(mut v: Value, closed_at: &str, closed_by: Option<(i64, &str)>) -> Value {
    v["state"] = json!("closed");
    v["state_reason"] = json!("completed");
    v["closed_at"] = json!(closed_at);
    v["updated_at"] = json!(closed_at);
    v["closed_by"] = closed_by.map(api_user).unwrap_or(Value::Null);
    v
}

/// A REST pull request object (`GET /pulls/{n}`), open, from `carol:fix` into `org:main`.
fn api_pull_request(
    id: i64,
    number: i64,
    user: (i64, &str),
    title: &str,
    body: &str,
    created_at: &str,
) -> Value {
    let mut v = json!({
        "url": format!("https://api.github.com/repos/{REPO}/pulls/{number}"),
        "id": id,
        "node_id": format!("PR_{id}"),
        "html_url": format!("https://github.com/{REPO}/pull/{number}"),
        "diff_url": format!("https://github.com/{REPO}/pull/{number}.diff"),
        "patch_url": format!("https://github.com/{REPO}/pull/{number}.patch"),
        "issue_url": format!("https://api.github.com/repos/{REPO}/issues/{number}"),
        "number": number,
        "state": "open",
        "locked": false,
        "title": title,
        "user": api_user(user),
        "body": body,
        "created_at": created_at,
        "updated_at": created_at,
        "closed_at": null,
        "merged_at": null,
        "merge_commit_sha": null,
        "assignee": null,
        "assignees": [],
        "requested_reviewers": [],
        "requested_teams": [],
        "labels": [],
        "milestone": null,
        "draft": false,
        "commits_url": format!("https://api.github.com/repos/{REPO}/pulls/{number}/commits")
    });
    let head = feed_pr_branch(
        "carol:fix",
        "fix",
        HEAD_SHA,
        (13, "carol"),
        Some(feed_repo_object(
            700,
            "carol/repo",
            (13, "carol"),
            "2020-04-01T00:00:00Z",
        )),
    );
    let base = feed_pr_branch(
        "org:main",
        "main",
        BASE_SHA,
        (11, "alice"),
        Some(feed_repo_object(
            REPO_ID,
            REPO,
            (ORG_ID, "org"),
            "2020-01-01T00:00:00Z",
        )),
    );
    let tail = json!({
        "head": head,
        "base": base,
        "author_association": "CONTRIBUTOR",
        "auto_merge": null,
        "active_lock_reason": null,
        "merged": false,
        "mergeable": true,
        "rebaseable": true,
        "mergeable_state": "clean",
        "merged_by": null,
        "comments": 2,
        "review_comments": 1,
        "maintainer_can_modify": false,
        "commits": 1,
        "additions": 10,
        "deletions": 3,
        "changed_files": 2
    });
    for (k, val) in tail.as_object().unwrap() {
        v[k] = val.clone();
    }
    v
}

/// Merge an [`api_pull_request`] object at `merged_at` by `merged_by`.
fn api_pr_merged(mut v: Value, merged_at: &str, merged_by: (i64, &str)) -> Value {
    v["state"] = json!("closed");
    v["closed_at"] = json!(merged_at);
    v["merged_at"] = json!(merged_at);
    v["updated_at"] = json!(merged_at);
    v["merged"] = json!(true);
    v["merged_by"] = api_user(merged_by);
    v["merge_commit_sha"] = json!(MERGE_SHA);
    v["mergeable"] = Value::Null;
    v["rebaseable"] = Value::Null;
    v["mergeable_state"] = json!("unknown");
    v
}

/// The object with the `v1.0` milestone (5001) attached.
fn with_milestone(mut v: Value) -> Value {
    v["milestone"] = api_milestone(5001, 7, "v1.0", (11, "alice"));
    v
}

fn api_milestone(id: i64, number: i64, title: &str, creator: (i64, &str)) -> Value {
    json!({
        "url": format!("https://api.github.com/repos/{REPO}/milestones/{number}"),
        "html_url": format!("https://github.com/{REPO}/milestone/{number}"),
        "id": id,
        "node_id": format!("MI_{id}"),
        "number": number,
        "title": title,
        "description": "Sprint",
        "creator": api_user(creator),
        "open_issues": 3,
        "closed_issues": 1,
        "state": "open",
        "created_at": "2020-04-01T00:00:00Z",
        "updated_at": "2020-05-01T00:00:00Z",
        "due_on": "2020-06-01T00:00:00Z",
        "closed_at": null
    })
}

/// The merged pull request 2 of `carol` with an assignee, two assignees, a
/// requested reviewer and a milestone (the stub sweep's fetch).
fn api_pr_two() -> Value {
    let mut v = api_pr_merged(
        api_pull_request(
            8102,
            2,
            (13, "carol"),
            "Fix the API",
            "Closes #1",
            "2020-05-01T10:00:00Z",
        ),
        "2020-05-04T12:00:00Z",
        (11, "alice"),
    );
    v["assignee"] = api_user((12, "bob"));
    v["assignees"] = json!([api_user((12, "bob")), api_user((14, "dave"))]);
    v["requested_reviewers"] = json!([api_user((11, "alice"))]);
    v["milestone"] = api_milestone(5001, 7, "v1.0", (11, "alice"));
    v
}

/// Pull request 2 seen as an issue (`GET /issues/2`): GitHub's issue view of
/// a pull request carries the same assignee(s) and milestone as the pull
/// request object - the stub upgrade writes the milestone row for the newest
/// event from the pull request first, so attaching the issue row must
/// tolerate it (the first production run of the pass died on exactly this:
/// a unique violation on `gha_milestones(id, event_id)`).
fn api_issue_two() -> Value {
    let mut v = api_issue_closed(
        api_issue(
            8202,
            2,
            (13, "carol"),
            "Fix the API",
            "Closes #1",
            "2020-05-01T10:00:00Z",
            true,
        ),
        "2020-05-04T12:00:00Z",
        Some((11, "alice")),
    );
    v["assignee"] = api_user((12, "bob"));
    v["assignees"] = json!([api_user((12, "bob")), api_user((14, "dave"))]);
    v["milestone"] = api_milestone(5001, 7, "v1.0", (11, "alice"));
    v
}

/// A stub `gha_pull_requests` row: what the writer stores from the 5-field
/// pull request objects GH Archive delivers since 2024-10 (zero created_at,
/// no user, title or state).
fn seed_pr_stub_row(
    id: i64,
    event_id: i64,
    number: i64,
    repo: (i64, &str),
    actor: (i64, &str),
    e_type: &str,
    created_at: &str,
) -> String {
    format!(
        "insert into gha_pull_requests(id, event_id, user_id, base_sha, head_sha, number, state, title, created_at, \
         updated_at, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at, dup_user_login) \
         values({id}, {event_id}, 0, '{BASE_SHA}', '{HEAD_SHA}', {number}, '', '', '0001-01-01 00:00:00', \
         '0001-01-01 00:00:00', {}, {}, {}, {}, {}, {}, '');",
        actor.0,
        sql_str(actor.1),
        repo.0,
        sql_str(repo.1),
        sql_str(e_type),
        sql_ts(created_at)
    )
}

/// Pull request 2 (id 8102) of `org/repo` with two stub rows (a
/// `PullRequestEvent` by carol and a `PullRequestReviewEvent` by bob).
fn pr_two_stub_seed() -> String {
    let mut s = seed_event(
        9000003,
        "PullRequestEvent",
        REPO,
        REPO_ID,
        (13, "carol"),
        "2020-05-03T10:02:00Z",
    );
    s.push_str(&seed_event(
        9000007,
        "PullRequestReviewEvent",
        REPO,
        REPO_ID,
        (12, "bob"),
        "2020-05-04T11:00:00Z",
    ));
    s.push_str(&seed_pr_stub_row(
        8102,
        9000003,
        2,
        (REPO_ID, REPO),
        (13, "carol"),
        "PullRequestEvent",
        "2020-05-03T10:02:00Z",
    ));
    s.push_str(&seed_pr_stub_row(
        8102,
        9000007,
        2,
        (REPO_ID, REPO),
        (12, "bob"),
        "PullRequestReviewEvent",
        "2020-05-04T11:00:00Z",
    ));
    s
}

const IP_PREFIX: &str = "ghapi2db issues prs";

#[test]
fn issues_prs_stub_rows_are_upgraded_from_the_api() {
    let sides = check(
        Case::new("ip_stubs", Pass::IssuesPrs)
            .env("GHA2DB_DEBUG", "1")
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/pulls/2", &api_pr_two());
                gh.get_ok("/repos/org/repo/issues/2", &api_issue_two());
                gh.get_ok(&issues_listing_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processing 1 repos, recent date: <recent>"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: 1 pull requests with stub rows"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: pull request 2 (8102): upgraded 2 stub rows, issue row attached: true"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: page 1: 0 objects, synthesized so far 0"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 1, restored 0"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        // both stub rows carry the current object now - except the event-time base/head shas
        let row = |eid: &str| {
            vec![
                eid.to_string(),
                "13".to_string(),
                "carol".to_string(),
                "closed".to_string(),
                "Fix the API".to_string(),
                "Closes #1".to_string(),
                "2020-05-01 10:00:00".to_string(),
                "2020-05-04 12:00:00".to_string(),
                "2020-05-04 12:00:00".to_string(),
                "2020-05-04 12:00:00".to_string(),
                "true".to_string(),
                "11".to_string(),
                "alice".to_string(),
                "12".to_string(),
                "5001".to_string(),
                BASE_SHA.to_string(),
                HEAD_SHA.to_string(),
                MERGE_SHA.to_string(),
                "2".to_string(),
                "10".to_string(),
                "<nil>".to_string(),
                "unknown".to_string(),
            ]
        };
        assert_eq!(
            s.query(
                "select event_id, user_id, dup_user_login, state, title, body, created_at::text, updated_at::text, \
                 closed_at::text, merged_at::text, merged::text, merged_by_id, dupn_merged_by_login, assignee_id, \
                 milestone_id, base_sha, head_sha, merge_commit_sha, comments::text, additions::text, \
                 mergeable::text, mergeable_state from gha_pull_requests order by event_id"
            ),
            vec![row("9000003"), row("9000007")]
        );
        assert_eq!(
            s.query("select event_id, assignee_id from gha_pull_requests_assignees order by 1, 2"),
            vec![
                vec!["9000003".to_string(), "12".to_string()],
                vec!["9000003".to_string(), "14".to_string()],
                vec!["9000007".to_string(), "12".to_string()],
                vec!["9000007".to_string(), "14".to_string()],
            ]
        );
        assert_eq!(
            s.query("select event_id, requested_reviewer_id from gha_pull_requests_requested_reviewers order by 1, 2"),
            vec![
                vec!["9000003".to_string(), "11".to_string()],
                vec!["9000007".to_string(), "11".to_string()],
            ]
        );
        // the milestone rows carry each event's own columns
        assert_eq!(
            s.query("select id, event_id, title, dup_actor_login, dup_type, dup_created_at::text from gha_milestones order by event_id"),
            vec![
                vec!["5001".to_string(), "9000003".to_string(), "v1.0".to_string(), "carol".to_string(), "PullRequestEvent".to_string(), "2020-05-03 10:02:00".to_string()],
                vec!["5001".to_string(), "9000007".to_string(), "v1.0".to_string(), "bob".to_string(), "PullRequestReviewEvent".to_string(), "2020-05-04 11:00:00".to_string()],
            ]
        );
        // the issue row is attached to the newest upgraded event; its milestone row for
        // that event already exists (written from the pull request above) and is left alone
        assert_eq!(
            s.query("select id, event_id, number, is_pull_request::text, state, title, closed_at::text, dup_actor_login, dup_type, dup_created_at::text, milestone_id, assignee_id from gha_issues where number = 2"),
            vec![vec![
                "8202".to_string(),
                "9000007".to_string(),
                "2".to_string(),
                "true".to_string(),
                "closed".to_string(),
                "Fix the API".to_string(),
                "2020-05-04 12:00:00".to_string(),
                "bob".to_string(),
                "PullRequestReviewEvent".to_string(),
                "2020-05-04 11:00:00".to_string(),
                "5001".to_string(),
                "12".to_string(),
            ]]
        );
        assert_eq!(s.count("select count(*) from gha_milestones"), 2);
        // the issue's extra assignee (the primary one is skipped, as in gha2db)
        assert_eq!(
            s.query(
                "select issue_id, event_id, assignee_id from gha_issues_assignees order by 1, 2, 3"
            ),
            vec![vec![
                "8202".to_string(),
                "9000007".to_string(),
                "14".to_string()
            ]]
        );
        assert_eq!(
            s.query("select label_id::text, dup_label_name from gha_issues_labels where event_id = 9000007"),
            vec![vec!["4002".to_string(), "area/api".to_string()]]
        );
        // new actors (the PR author, the second assignee) are upserted
        assert_eq!(
            s.query("select id, login from gha_actors where id in (13, 14) order by id"),
            vec![
                vec!["13".to_string(), "carol".to_string()],
                vec!["14".to_string(), "dave".to_string()],
            ]
        );
        // no synthetic events: the stub sweep only updates rows
        assert_eq!(
            s.count("select count(*) from gha_events where id > 9000007"),
            0
        );
        assert_eq!(
            api_requests(s),
            vec![
                format!("GET /repos/org/repo/issues/2 accept={V3_ACCEPT} auth=tok1"),
                issues_listing_request(REPO, 1),
                format!("GET /repos/org/repo/pulls/2 accept={V3_ACCEPT} auth=tok1"),
            ]
        );
        assert_polled_once(s, "tok1");
    });
}

#[test]
fn issues_prs_deleted_pull_request_keeps_its_stub_rows() {
    // GitHub answers 404 for a pull request that still has stub rows (deleted PR): api_page is
    // silent on 404, the sweep says so in debug mode and leaves the rows for the next run
    let sides = check(
        Case::new("ip_gone", Pass::IssuesPrs)
            .env("GHA2DB_DEBUG", "1")
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                gh.get("/repos/org/repo/pulls/2", vec![Scripted::not_found()]);
                gh.get_ok(&issues_listing_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: 1 pull requests with stub rows"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: pull request 2 (8102): not available on GitHub, stub rows kept"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 1, restored 0"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 0 stub rows of 0 pull requests, attached 0 issue rows"),
        );
        s.expect_no_prefix(0, "WARNING:");
        // the two stub rows are untouched
        assert_eq!(
            s.count("select count(*) from gha_pull_requests where id = 8102 and created_at < '1900-01-01'"),
            2
        );
        assert_eq!(
            api_requests(s),
            vec![
                issues_listing_request(REPO, 1),
                format!("GET /repos/org/repo/pulls/2 accept={V3_ACCEPT} auth=tok1"),
            ]
        );
    });
}

#[test]
fn issues_prs_requests_rotate_through_the_tokens() {
    // Bug 65: the restore passes used to pick one client per repository (the
    // hint at the start of the pass, refreshed every 20 repositories) - a
    // repository with thousands of stub pull requests exhausted that token and
    // every following request of the pass was "rate limited, … skipping" while
    // the other 48 production tokens kept all their points. Every request now
    // takes the token with the most remaining points as seen in the answers:
    // both tokens are unknown at first (tok1 serves the first request, tok2
    // the second), then tok2 - one point ahead - takes the third.
    let sides = check(
        Case::new("ip_tokens", Pass::IssuesPrs)
            .oauth(Some("tok1,tok2"))
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                gh.count_points(true);
                gh.set_rate(Some("tok1"), 5000, 4000, 3600);
                gh.set_rate(Some("tok2"), 5000, 4002, 3600);
                gh.get_ok("/repos/org/repo/pulls/2", &api_pr_two());
                gh.get_ok("/repos/org/repo/issues/2", &api_issue_two());
                gh.get_ok(&issues_listing_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        assert_eq!(rate_limit_requests(s, "tok1"), 1, "{:#?}", s.requests());
        assert_eq!(rate_limit_requests(s, "tok2"), 1, "{:#?}", s.requests());
        let api = api_requests(s);
        assert_eq!(api.len(), 3, "{api:#?}");
        let tok1 = api.iter().filter(|r| r.ends_with(" auth=tok1")).count();
        let tok2 = api.iter().filter(|r| r.ends_with(" auth=tok2")).count();
        assert_eq!((tok1, tok2), (1, 2), "{api:#?}");
    });
}

#[test]
fn issues_prs_exhausted_token_is_retried_on_the_next_one() {
    // Bug 65 (part 2): `GET /rate_limit` no longer reflects the real usage
    // (2026-09: it reported 5000 remaining for tokens whose answers said 0),
    // so the token choice follows the `X-RateLimit-*` headers of the answers:
    // tok1 answers "rate limit exceeded" to the first request (while
    // `/rate_limit` still shows its 4000 points), the request is repeated with
    // tok2 at once - nothing is "rate limited, … skipping" - and tok1 is left
    // alone until its reset.
    let sides = check(
        Case::new("ip_stale", Pass::IssuesPrs)
            .env("GHA2DB_GITHUB_DEBUG", "1")
            .oauth(Some("tok1,tok2"))
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                gh.set_rate(Some("tok1"), 5000, 4000, 3600);
                gh.set_rate(Some("tok2"), 5000, 3000, 3600);
                gh.get(
                    "/repos/org/repo/pulls/2",
                    vec![
                        Scripted::rate_limited(5000, 3600),
                        Scripted::ok(&api_pr_two()),
                    ],
                );
                gh.get_ok("/repos/org/repo/issues/2", &api_issue_two());
                gh.get_ok(&issues_listing_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        s.expect_line(0, "token 0 exhausted until <now> (1 tokens left)");
        s.expect_no_prefix(
            0,
            &format!("{IP_PREFIX}: org/repo pull request 2: rate limited"),
        );
        assert!(
            !s.lines(0).iter().any(|l| l.contains("rate limited")),
            "{:#?}",
            s.lines(0)
        );
        let api = api_requests(s);
        assert_eq!(api.len(), 4, "{api:#?}");
        let tok1: Vec<&String> = api.iter().filter(|r| r.ends_with(" auth=tok1")).collect();
        assert_eq!(
            tok1,
            vec![&format!(
                "GET /repos/org/repo/pulls/2 accept={V3_ACCEPT} auth=tok1"
            )],
            "{api:#?}"
        );
        assert_eq!(
            api.iter().filter(|r| r.ends_with(" auth=tok2")).count(),
            3,
            "{api:#?}"
        );
    });
}

#[test]
fn issues_prs_listing_synthesizes_unknown_issues_and_prs() {
    let sides = check(
        Case::new("ip_listing", Pass::IssuesPrs)
            .env("GHA2DB_DEBUG", "1")
            .seed(&issue_and_pr_seed())
            .setup(|gh| {
                gh.get_ok(
                    &issues_listing_page_path(REPO, 1),
                    &json!([
                        // known: issue 1 has a gha_issues row, PR 2 a good gha_pull_requests row
                        api_issue(
                            7001,
                            1,
                            (11, "alice"),
                            "Issue 1",
                            "b",
                            "2020-03-01T12:00:00Z",
                            false
                        ),
                        api_issue(
                            7202,
                            2,
                            (12, "bob"),
                            "PR 2",
                            "b",
                            "2020-04-01T08:00:00Z",
                            true
                        ),
                        // unknown: an open issue, a closed one, a merged pull request
                        api_issue(
                            7003,
                            3,
                            (11, "alice"),
                            "Open issue",
                            "Please fix",
                            "2020-05-01T09:00:00Z",
                            false
                        ),
                        api_issue_closed(
                            api_issue(
                                7004,
                                4,
                                (12, "bob"),
                                "Closed issue",
                                "Done",
                                "2020-05-02T09:00:00Z",
                                false
                            ),
                            "2020-05-03T09:30:00Z",
                            Some((11, "alice")),
                        ),
                        with_milestone(api_issue_closed(
                            api_issue(
                                7205,
                                5,
                                (13, "carol"),
                                "Merged PR",
                                "Fixes #4",
                                "2020-05-02T10:00:00Z",
                                true
                            ),
                            "2020-05-04T10:00:00Z",
                            Some((11, "alice")),
                        )),
                    ]),
                );
                // the pull request and its issue view carry the same milestone (bug 67:
                // the synthetic event writes both objects, the milestone row must be
                // written once)
                gh.get_ok(
                    "/repos/org/repo/pulls/5",
                    &with_milestone(api_pr_merged(
                        api_pull_request(
                            8105,
                            5,
                            (13, "carol"),
                            "Merged PR",
                            "Fixes #4",
                            "2020-05-02T10:00:00Z",
                        ),
                        "2020-05-04T10:00:00Z",
                        (11, "alice"),
                    )),
                );
            }),
    );
    both(&sides, |s| {
        let i3 = ISSUE_BASE + 2 * 7003;
        let i4 = ISSUE_BASE + 2 * 7004;
        let p5 = PR_BASE + 2 * 8105;
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: 0 pull requests with stub rows"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: synthesized IssuesEvent opened {i3} (2020-05-01 09:00:00 +0000 UTC)"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: synthesized IssuesEvent closed {} (2020-05-03 09:30:00 +0000 UTC)", i4 + 1),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: synthesized PullRequestEvent closed {} (2020-05-04 10:00:00 +0000 UTC)", p5 + 1),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: page 1: 5 objects, synthesized so far 5"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 5, restored 5"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: restored events by type: IssuesEvent 3, PullRequestEvent 2"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 0 stub rows of 0 pull requests, attached 0 issue rows"),
        );
        // deterministic ids in the issue/PR bands, the object's own times and actors
        assert_eq!(
            s.query("select id, type, actor_id, dup_actor_login, created_at::text, org_id, dup_repo_name from gha_events where id > 1000 order by id"),
            vec![
                vec![i3.to_string(), "IssuesEvent".to_string(), "11".to_string(), "alice".to_string(), "2020-05-01 09:00:00".to_string(), "1".to_string(), REPO.to_string()],
                vec![i4.to_string(), "IssuesEvent".to_string(), "12".to_string(), "bob".to_string(), "2020-05-02 09:00:00".to_string(), "1".to_string(), REPO.to_string()],
                vec![(i4 + 1).to_string(), "IssuesEvent".to_string(), "11".to_string(), "alice".to_string(), "2020-05-03 09:30:00".to_string(), "1".to_string(), REPO.to_string()],
                vec![p5.to_string(), "PullRequestEvent".to_string(), "13".to_string(), "carol".to_string(), "2020-05-02 10:00:00".to_string(), "1".to_string(), REPO.to_string()],
                vec![(p5 + 1).to_string(), "PullRequestEvent".to_string(), "11".to_string(), "alice".to_string(), "2020-05-04 10:00:00".to_string(), "1".to_string(), REPO.to_string()],
            ]
        );
        assert_eq!(
            s.query("select event_id, action, number, issue_id, pull_request_id from gha_payloads where event_id > 1000 order by event_id"),
            vec![
                vec![i3.to_string(), "opened".to_string(), "3".to_string(), "7003".to_string(), "<nil>".to_string()],
                vec![i4.to_string(), "opened".to_string(), "4".to_string(), "7004".to_string(), "<nil>".to_string()],
                vec![(i4 + 1).to_string(), "closed".to_string(), "4".to_string(), "7004".to_string(), "<nil>".to_string()],
                vec![p5.to_string(), "opened".to_string(), "5".to_string(), "7205".to_string(), "8105".to_string()],
                vec![(p5 + 1).to_string(), "closed".to_string(), "5".to_string(), "7205".to_string(), "8105".to_string()],
            ]
        );
        // every synthetic event carries the current object (state included): the latest row wins
        assert_eq!(
            s.query("select id, event_id, number, state, is_pull_request::text, closed_at::text from gha_issues where event_id > 1000 order by event_id"),
            vec![
                vec!["7003".to_string(), i3.to_string(), "3".to_string(), "open".to_string(), "false".to_string(), "<nil>".to_string()],
                vec!["7004".to_string(), i4.to_string(), "4".to_string(), "closed".to_string(), "false".to_string(), "2020-05-03 09:30:00".to_string()],
                vec!["7004".to_string(), (i4 + 1).to_string(), "4".to_string(), "closed".to_string(), "false".to_string(), "2020-05-03 09:30:00".to_string()],
                vec!["7205".to_string(), p5.to_string(), "5".to_string(), "closed".to_string(), "true".to_string(), "2020-05-04 10:00:00".to_string()],
                vec!["7205".to_string(), (p5 + 1).to_string(), "5".to_string(), "closed".to_string(), "true".to_string(), "2020-05-04 10:00:00".to_string()],
            ]
        );
        assert_eq!(
            s.query("select id, event_id, number, state, merged::text, merged_by_id, dup_actor_login, dup_type from gha_pull_requests where event_id > 1000 order by event_id"),
            vec![
                vec!["8105".to_string(), p5.to_string(), "5".to_string(), "closed".to_string(), "true".to_string(), "11".to_string(), "carol".to_string(), "PullRequestEvent".to_string()],
                vec!["8105".to_string(), (p5 + 1).to_string(), "5".to_string(), "closed".to_string(), "true".to_string(), "11".to_string(), "alice".to_string(), "PullRequestEvent".to_string()],
            ]
        );
        // the PR's base/head forkees and the issue's label come along
        assert_eq!(
            s.column(&format!(
                "select full_name from gha_forkees where event_id = {p5} order by id"
            )),
            vec![REPO.to_string(), "carol/repo".to_string()]
        );
        // one milestone row per synthetic PR event (the issue view and the pull
        // request share it - bug 67), referenced by both objects
        assert_eq!(
            s.query("select id, event_id, title, creator_id, dup_type from gha_milestones where event_id > 1000 order by event_id"),
            vec![
                vec!["5001".to_string(), p5.to_string(), "v1.0".to_string(), "11".to_string(), "PullRequestEvent".to_string()],
                vec!["5001".to_string(), (p5 + 1).to_string(), "v1.0".to_string(), "11".to_string(), "PullRequestEvent".to_string()],
            ]
        );
        assert_eq!(
            s.column(&format!(
                "select milestone_id from gha_issues where event_id = {p5} union all select milestone_id from gha_pull_requests where event_id = {p5}"
            )),
            vec!["5001".to_string(), "5001".to_string()]
        );
        assert_eq!(
            s.column(&format!(
                "select dup_label_name from gha_issues_labels where event_id = {i3}"
            )),
            vec!["area/api".to_string()]
        );
        // only the unknown pull request is fetched
        assert_eq!(
            api_requests(s),
            vec![
                issues_listing_request(REPO, 1),
                format!("GET /repos/org/repo/pulls/5 accept={V3_ACCEPT} auth=tok1"),
            ]
        );
        assert_polled_once(s, "tok1");
    });
}

#[test]
fn issues_prs_are_idempotent_and_leave_known_objects_alone() {
    let sides = check(
        Case::new("ip_twice", Pass::IssuesPrs)
            .runs(2)
            .env("GHA2DB_DEBUG", "1")
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/pulls/2", &api_pr_two());
                gh.get_ok("/repos/org/repo/issues/2", &api_issue_two());
                let open = api_issue(
                    7003,
                    3,
                    (11, "alice"),
                    "Open issue",
                    "Please fix",
                    "2020-05-01T09:00:00Z",
                    false,
                );
                gh.get(
                    &issues_listing_page_path(REPO, 1),
                    vec![
                        // first run: the issue is open; second run: closed since — the row
                        // exists now, so the state fix belongs to the events pass, not to this one
                        Scripted::ok(&json!([open.clone()])),
                        Scripted::ok(&json!([api_issue_closed(
                            open,
                            "2020-05-05T09:00:00Z",
                            Some((12, "bob"))
                        )])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        let i3 = ISSUE_BASE + 2 * 7003;
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 2, restored 1"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: synthesized IssuesEvent opened {i3} (2020-05-01 09:00:00 +0000 UTC)"),
        );
        // second run: no stub rows are left and the issue is known — nothing to do
        s.expect_line(
            1,
            &format!("{IP_PREFIX}: org/repo: 0 pull requests with stub rows"),
        );
        s.expect_line(
            1,
            &format!("{IP_PREFIX}: org/repo: page 1: 1 objects, synthesized so far 0"),
        );
        s.expect_no_prefix(1, &format!("{IP_PREFIX}: org/repo: synthesized "));
        s.expect_line(
            1,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 1, restored 0"),
        );
        s.expect_line(
            1,
            &format!("{IP_PREFIX}: upgraded 0 stub rows of 0 pull requests, attached 0 issue rows"),
        );
        // the first run's row keeps the object as it was then (open, no closed_at)
        assert_eq!(
            s.query("select event_id, state, closed_at::text, dup_actor_login from gha_issues where id = 7003 order by event_id"),
            vec![vec![
                i3.to_string(),
                "open".to_string(),
                "<nil>".to_string(),
                "alice".to_string()
            ]]
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id > 9000007"),
            1
        );
        assert_eq!(
            s.count("select count(*) from gha_pull_requests where created_at < '1900-01-01'"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_issues where number = 2"),
            1
        );
        // the second run fetches no pull request or issue object
        let reqs = s.requests();
        assert_eq!(
            reqs.iter().filter(|r| r.contains("/pulls/2 ")).count(),
            1,
            "{reqs:?}"
        );
        assert_eq!(
            reqs.iter().filter(|r| r.contains("/issues/2 ")).count(),
            1,
            "{reqs:?}"
        );
    });
}

#[test]
fn issues_prs_rows_under_historical_names_belong_to_the_repository() {
    // org/repo (id 500) used to be org/old: the stub row, the issue row of PR 2 and the good row of
    // PR 6 were written under the old name - the sweep works by repository id, so the stub is
    // upgraded under the current name, no issue row is attached twice and PR 6 is not synthesized
    let sides = check(
        Case::new("ip_names", Pass::IssuesPrs)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(REPO_ID, "org/old", None))
            .seed(&seed_event(
                900,
                "PullRequestEvent",
                "org/old",
                REPO_ID,
                (13, "carol"),
                "2019-02-01T10:00:00Z",
            ))
            .seed(&seed_pr_stub_row(
                8102,
                900,
                2,
                (REPO_ID, "org/old"),
                (13, "carol"),
                "PullRequestEvent",
                "2019-02-01T10:00:00Z",
            ))
            .seed(&seed_issue_row(8202, 900, 2, true))
            .seed(&seed_pr_row(8106, 900, 6))
            .seed("update gha_issues set dup_repo_name = 'org/old' where event_id = 900;")
            .seed("update gha_pull_requests set dup_repo_name = 'org/old' where event_id = 900;")
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, REPO,
                    )
                    .issue(RECENT_TS))]))],
                );
                gh.get_ok("/repos/org/repo/pulls/2", &api_pr_two());
                gh.get_ok(
                    &issues_listing_page_path(REPO, 1),
                    &json!([api_issue(
                        7206,
                        6,
                        (12, "bob"),
                        "Old PR",
                        "",
                        "2020-05-02T10:00:00Z",
                        true
                    )]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db scope: 1 repos from gha_repos (1 ids), 1 historical names skipped",
        );
        s.expect_line(0, "Historical names skipped: [org/old]");
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: 1 pull requests with stub rows"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: pull request 2 (8102): upgraded 1 stub rows, issue row attached: false"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: page 1: 1 objects, synthesized so far 0"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 2, restored 0"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 1 stub rows of 1 pull requests, attached 0 issue rows"),
        );
        // the upgraded row keeps its event's (historical) repository name
        assert_eq!(
            s.query("select event_id, dup_repo_name, state, title, created_at::text from gha_pull_requests where id = 8102"),
            vec![vec![
                "900".to_string(),
                "org/old".to_string(),
                "closed".to_string(),
                "Fix the API".to_string(),
                "2020-05-01 10:00:00".to_string(),
            ]]
        );
        assert_eq!(
            s.count("select count(*) from gha_issues where number = 2"),
            1
        );
        assert_eq!(
            s.count(
                "select count(*) from gha_events where id > 9000007 or id > 1000 and id < 9000000"
            ),
            0
        );
        // no GET under the old name, no /issues/2 (the row exists), no /pulls/6 (a good row exists)
        let reqs: Vec<String> = s
            .requests()
            .into_iter()
            .filter(|r| r.starts_with("GET /repos/"))
            .collect();
        assert_eq!(
            reqs,
            vec![
                issues_listing_request(REPO, 1),
                format!("GET /repos/org/repo/pulls/2 accept={V3_ACCEPT} auth=tok1"),
            ]
        );
    });
}

#[test]
fn issues_prs_heartbeat_gate_skips_quiet_listings() {
    let sides = check(
        Case::new("ip_hb", Pass::IssuesPrs)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(501, "org/quiet", None))
            .seed(&seed_repo(503, "org/gone", None))
            // a stub row in the quiet repository: the DB-driven sweep still fills it
            .seed(&seed_event(
                9000009,
                "PullRequestEvent",
                "org/quiet",
                501,
                (13, "carol"),
                "2020-05-03T10:09:00Z",
            ))
            .seed(&seed_pr_stub_row(
                8109,
                9000009,
                9,
                (501, "org/quiet"),
                (13, "carol"),
                "PullRequestEvent",
                "2020-05-03T10:09:00Z",
            ))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Err("NOT_FOUND"),
                        Ok(HbNode::new(501, "org/quiet").pushed(OLD).issue(OLD)),
                        Ok(HbNode::new(REPO_ID, REPO).issue(RECENT_TS)),
                    ]))],
                );
                gh.get_ok(
                    &issues_listing_page_path(REPO, 1),
                    &json!([api_issue(
                        7003,
                        3,
                        (11, "alice"),
                        "Open issue",
                        "Please fix",
                        "2020-05-01T09:00:00Z",
                        false
                    )]),
                );
                let mut pr = api_pull_request(
                    8109,
                    9,
                    (13, "carol"),
                    "Quiet PR",
                    "",
                    "2020-05-01T10:00:00Z",
                );
                pr["url"] = json!("https://api.github.com/repos/org/quiet/pulls/9");
                gh.get_ok("/repos/org/quiet/pulls/9", &pr);
                gh.get_ok(
                    "/repos/org/quiet/issues/9",
                    &api_issue(
                        8209,
                        9,
                        (13, "carol"),
                        "Quiet PR",
                        "",
                        "2020-05-01T10:00:00Z",
                        true,
                    ),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                1,
                "2 found, 1 not found, 0 moved, 0 unknown, 0 archived",
                [0, 1, 0, 0, 0, 0],
            ),
        );
        s.expect_line(
            0,
            &format!(
                "{IP_PREFIX}: processing 2 repos (heartbeat: 1 skipped), recent date: <recent>"
            ),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/quiet: pull request 9 (8109): upgraded 1 stub rows, issue row attached: true"),
        );
        s.expect_line(
            0,
            &format!(
                "{IP_PREFIX}: org/quiet: no issue or PR updates since <recent>, listing skipped"
            ),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 2 repos, 1 pages, checked 2, restored 1"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 1 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        assert_eq!(
            s.query("select event_id, user_id, title, dup_repo_name from gha_pull_requests where id = 8109"),
            vec![vec!["9000009".to_string(), "13".to_string(), "Quiet PR".to_string(), "org/quiet".to_string()]]
        );
        assert_eq!(
            s.query(
                "select id, event_id, dup_repo_name, dup_repo_id from gha_issues where number = 9"
            ),
            vec![vec![
                "8209".to_string(),
                "9000009".to_string(),
                "org/quiet".to_string(),
                "501".to_string()
            ]]
        );
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/gone/")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/quiet/issues?")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/quiet/pulls/9 ")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/repo/issues?")),
            "{reqs:?}"
        );
    });
}

#[test]
fn issues_prs_hidden_actors_and_actor_filters() {
    let sides = check(
        Case::new("ip_hidden", Pass::IssuesPrs)
            .hide(&format!("sha1\n{ALICE_SHA1}\n"))
            .env("GHA2DB_ACTORS_FILTER", "1")
            .env("GHA2DB_ACTORS_FORBID", "^bob$")
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                // the pull request author and merger is alice (hidden)
                let mut pr = api_pr_two();
                pr["user"] = api_user((11, "alice"));
                gh.get_ok("/repos/org/repo/pulls/2", &pr);
                let mut issue = api_issue_two();
                issue["user"] = api_user((11, "alice"));
                gh.get_ok("/repos/org/repo/issues/2", &issue);
                gh.get_ok(
                    &issues_listing_page_path(REPO, 1),
                    &json!([
                        // bob is forbidden by the actor filter: not synthesized
                        api_issue(
                            7003,
                            3,
                            (12, "bob"),
                            "Bob's issue",
                            "",
                            "2020-05-01T09:00:00Z",
                            false
                        ),
                        api_issue(
                            7004,
                            4,
                            (11, "alice"),
                            "Alice's issue",
                            "",
                            "2020-05-02T09:00:00Z",
                            false
                        ),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        let i4 = ISSUE_BASE + 2 * 7004;
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 3, restored 1"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        // GDPR: alice is anonymised in every written column
        let anon = format!("anon-{ALICE_SHA1}");
        assert_eq!(
            s.query("select distinct dup_user_login, dupn_merged_by_login from gha_pull_requests where id = 8102"),
            vec![vec![anon.clone(), anon.clone()]]
        );
        assert_eq!(
            s.column("select dup_user_login from gha_issues where number = 2"),
            vec![anon.clone()]
        );
        assert_eq!(
            s.query(&format!(
                "select dup_actor_login from gha_events where id = {i4}"
            )),
            vec![vec![anon.clone()]]
        );
        assert_eq!(
            s.column(&format!(
                "select dup_user_login from gha_issues where event_id = {i4}"
            )),
            vec![anon.clone()]
        );
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_actors where login = '{anon}'"
            )),
            1
        );
        assert_eq!(
            s.count("select count(*) from gha_issues where id = 7003"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id > 9000007"),
            1
        );
    });
}

#[test]
fn issues_prs_skip_mismatched_and_unavailable_objects() {
    let sides = check(
        Case::new("ip_bad", Pass::IssuesPrs)
            .loose(&format!("WARNING: {IP_PREFIX}: org/repo: cannot unmarshal an issue: "))
            .seed(&pr_two_stub_seed())
            .seed(&seed_event(9000016, "PullRequestEvent", REPO, REPO_ID, (13, "carol"), "2020-05-03T10:16:00Z"))
            .seed(&seed_pr_stub_row(8106, 9000016, 6, (REPO_ID, REPO), (13, "carol"), "PullRequestEvent", "2020-05-03T10:16:00Z"))
            .setup(|gh| {
                // pull request 2 is another object on GitHub than in the database
                let mut pr = api_pr_two();
                pr["id"] = json!(9999);
                gh.get_ok("/repos/org/repo/pulls/2", &pr);
                // pull request 6 comes without an id
                gh.get_ok("/repos/org/repo/pulls/6", &json!({"number": 6}));
                // the listing: a pull request GitHub no longer serves, an id-less object,
                // a good issue and a malformed element that ends the listing
                gh.get_ok(
                    &issues_listing_page_path(REPO, 1),
                    &json!([
                        api_issue(7207, 7, (13, "carol"), "Gone PR", "", "2020-05-01T10:00:00Z", true),
                        {"number": 77},
                        api_issue(7008, 8, (11, "alice"), "Good issue", "", "2020-05-02T09:00:00Z", false),
                        "bad",
                        api_issue(7009, 9, (11, "alice"), "Never reached", "", "2020-05-02T09:00:00Z", false),
                    ]),
                );
                gh.get("/repos/org/repo/pulls/7", vec![Scripted::not_found()]);
            }),
    );
    both(&sides, |s| {
        let i8 = ISSUE_BASE + 2 * 7008;
        s.expect_line(
            0,
            &format!("WARNING: {IP_PREFIX}: org/repo: pull request 2 is 9999 on GitHub, 8102 in the database, skipping"),
        );
        s.expect_line(
            0,
            &format!("WARNING: {IP_PREFIX}: org/repo pull request 6: pull request object without an id, skipping"),
        );
        s.expect_prefix(
            0,
            &format!("WARNING: {IP_PREFIX}: org/repo: cannot unmarshal an issue: "),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 4, restored 1"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 0 stub rows of 0 pull requests, attached 0 issue rows"),
        );
        // nothing was upgraded, only the good issue was synthesized
        assert_eq!(
            s.count("select count(*) from gha_pull_requests where created_at < '1900-01-01'"),
            3
        );
        assert_eq!(
            s.column("select id from gha_events where id > 9000016 order by id"),
            vec![i8.to_string()]
        );
        assert_eq!(
            s.count("select count(*) from gha_issues where id = 7009"),
            0
        );
        assert_eq!(
            api_requests(s),
            vec![
                issues_listing_request(REPO, 1),
                format!("GET /repos/org/repo/pulls/2 accept={V3_ACCEPT} auth=tok1"),
                format!("GET /repos/org/repo/pulls/6 accept={V3_ACCEPT} auth=tok1"),
                format!("GET /repos/org/repo/pulls/7 accept={V3_ACCEPT} auth=tok1"),
            ]
        );
        assert_polled_once(s, "tok1");
    });
}

#[test]
fn issues_prs_listing_pages_follow_the_link_header() {
    let sides = check(
        Case::new("ip_paging", Pass::IssuesPrs)
            .env("GHA2DB_DEBUG", "1")
            .setup(|gh| {
                gh.get(
                    &issues_listing_page_path(REPO, 1),
                    vec![Scripted::ok(&json!([
                        api_issue(
                            7003,
                            3,
                            (11, "alice"),
                            "Issue 3",
                            "",
                            "2020-05-01T09:00:00Z",
                            false
                        ),
                        api_issue(
                            7004,
                            4,
                            (12, "bob"),
                            "Issue 4",
                            "",
                            "2020-05-01T09:01:00Z",
                            false
                        ),
                    ]))
                    .paged(&issues_listing_base(REPO), 1, 2)],
                );
                gh.get(
                    &issues_listing_page_path(REPO, 2),
                    vec![Scripted::ok(&json!([api_issue(
                        7005,
                        5,
                        (11, "alice"),
                        "Issue 5",
                        "",
                        "2020-05-01T09:02:00Z",
                        false
                    ),]))
                    .paged(&issues_listing_base(REPO), 2, 2)],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: page 1: 2 objects, synthesized so far 2"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: page 2: 1 objects, synthesized so far 3"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 2 pages, checked 3, restored 3"),
        );
        assert_eq!(
            s.column("select number from gha_issues where event_id > 1000 order by number"),
            vec!["3".to_string(), "4".to_string(), "5".to_string()]
        );
        assert_eq!(
            api_requests(s),
            vec![
                issues_listing_request(REPO, 1),
                issues_listing_request(REPO, 2)
            ],
        );
        assert_polled_once(s, "tok1");
    });
}

#[test]
fn issues_prs_run_the_targeted_postprocess() {
    let sides = check(
        Case::new("ip_pp", Pass::IssuesPrs)
            .util_sql()
            .seed(&pr_two_stub_seed())
            .seed("insert into gha_texts(event_id, body, created_at, repo_id, repo_name, actor_id, actor_login, type) values(1000, 'seed', '2020-02-01 10:00:00', 500, 'org/repo', 11, 'alice', 'IssuesEvent');")
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/pulls/2", &api_pr_two());
                gh.get_ok("/repos/org/repo/issues/2", &api_issue_two());
                gh.get_ok(
                    &issues_listing_page_path(REPO, 1),
                    &json!([
                        api_issue(
                            7003,
                            3,
                            (11, "alice"),
                            "Open issue",
                            "Please fix",
                            "2020-05-01T09:00:00Z",
                            false
                        ),
                        api_issue_closed(
                            api_issue(
                                7205,
                                5,
                                (13, "carol"),
                                "Merged PR",
                                "Fixes #4",
                                "2020-05-02T10:00:00Z",
                                true
                            ),
                            "2020-05-04T10:00:00Z",
                            Some((11, "alice")),
                        ),
                    ]),
                );
                gh.get_ok(
                    "/repos/org/repo/pulls/5",
                    &api_pr_merged(
                        api_pull_request(
                            8105,
                            5,
                            (13, "carol"),
                            "Merged PR",
                            "Fixes #4",
                            "2020-05-02T10:00:00Z",
                        ),
                        "2020-05-04T10:00:00Z",
                        (11, "alice"),
                    ),
                );
            }),
    );
    both(&sides, |s| {
        let i3 = ISSUE_BASE + 2 * 7003;
        let p5 = PR_BASE + 2 * 8105;
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: processed 1 repos, 1 pages, checked 3, restored 3"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        // 2 upgraded stub event ids + 3 synthetic events
        s.expect_line(
            0,
            "targeted postprocess executed for 5 restored event id(s)",
        );
        // texts: the upgraded rows' title and body, the synthesized objects' ones
        assert_eq!(
            s.query("select event_id, body, type from gha_texts where event_id > 1000 order by event_id, body"),
            vec![
                vec!["9000003".to_string(), "Closes #1".to_string(), "PullRequestEvent".to_string()],
                vec!["9000003".to_string(), "Fix the API".to_string(), "PullRequestEvent".to_string()],
                vec!["9000007".to_string(), "Closes #1".to_string(), "PullRequestReviewEvent".to_string()],
                vec!["9000007".to_string(), "Fix the API".to_string(), "PullRequestReviewEvent".to_string()],
                vec![i3.to_string(), "Open issue".to_string(), "IssuesEvent".to_string()],
                vec![i3.to_string(), "Please fix".to_string(), "IssuesEvent".to_string()],
                vec![p5.to_string(), "Fixes #4".to_string(), "PullRequestEvent".to_string()],
                vec![p5.to_string(), "Merged PR".to_string(), "PullRequestEvent".to_string()],
                vec![(p5 + 1).to_string(), "Fixes #4".to_string(), "PullRequestEvent".to_string()],
                vec![(p5 + 1).to_string(), "Merged PR".to_string(), "PullRequestEvent".to_string()],
            ]
        );
        // the issue-PR links: the attached issue row of PR 2, the synthesized pair of PR 5
        assert_eq!(
            s.query("select issue_id, pull_request_id, number from gha_issues_pull_requests order by number"),
            vec![
                vec!["8202".to_string(), "8102".to_string(), "2".to_string()],
                vec!["7205".to_string(), "8105".to_string(), "5".to_string()],
            ]
        );
        assert_eq!(
            s.query(&format!("select label_id::text, dup_label_name from gha_issues_labels where event_id = {i3}")),
            vec![vec!["4002".to_string(), "area/api".to_string()]]
        );
    });
}

// ---------------------------------------------------------------------------
// Scenarios: bug 68 - a repository name listed under several ids
// ---------------------------------------------------------------------------

/// The placeholder id of `org/repo` (bug 68): a `gha_repos` row with one old
/// native event and the artificial events written under it by the old
/// `max(repo_id)` rule.
const PLACEHOLDER_ID: i64 = 900;

/// `org/repo` under two ids: the placeholder 900 (a `CreateEvent` from 2015
/// plus an artificial event from 2019, so `max(repo_id)` returns it from
/// `gha_events` and from `gha_repos`) and the real 500 (the base seed's 2020
/// `IssuesEvent`).
fn two_ids_seed() -> String {
    let mut s = seed_repo(PLACEHOLDER_ID, REPO, None);
    s.push_str(&seed_event(
        1,
        "CreateEvent",
        REPO,
        PLACEHOLDER_ID,
        (11, "alice"),
        "2015-08-10T12:00:00Z",
    ));
    s.push_str(&seed_event(
        ARTIFICIAL_BASE + 1,
        "IssuesEvent",
        REPO,
        PLACEHOLDER_ID,
        (11, "alice"),
        "2019-01-01T00:00:00Z",
    ));
    s
}

/// Every table carrying a repository id of rows written after the seed
/// (event ids above the seeded ones) with the distinct ids seen.
fn repo_ids_written(s: &Side) -> Vec<(String, Vec<String>)> {
    let cond = format!("event_id > {ARTIFICIAL_BASE} + 1 or event_id < 0");
    let mut res = vec![(
        "gha_events".to_string(),
        s.column(&format!(
            "select distinct repo_id::text || '/' || coalesce(org_id::text, '-') from gha_events where id > {ARTIFICIAL_BASE} + 1 or id < 0 order by 1"
        )),
    )];
    for t in [
        "gha_issues",
        "gha_pull_requests",
        "gha_payloads",
        "gha_milestones",
        "gha_issues_labels",
        "gha_forkees",
    ] {
        res.push((
            t.to_string(),
            s.column(&format!(
                "select distinct dup_repo_id::text from {t} where {cond} order by 1"
            )),
        ));
    }
    res
}

#[test]
fn repo_ids_artificial_events_use_the_current_id() {
    // Bug 68: the artificial event rows resolved the repository id with
    // `max(repo_id)` over the name's events (= the placeholder 900 here),
    // which is self-reinforcing; the current id is the one with the newest
    // native event under the name (500).
    let issue = IssueSpec::new(7001, 1)
        .labels(vec![(31, "bug")])
        .milestone(milestone(41, 1, "v1.0"));
    let pr = IssueSpec::new(7002, 2).pr().state("closed");
    let pr2 = pr.clone();
    let sides = check(
        Case::new("b68_events", Pass::Events)
            .seed(&two_ids_seed())
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5001,
                            Some("labeled"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&issue)
                        ),
                        issue_event(
                            5002,
                            Some("closed"),
                            (12, "bob"),
                            "2020-05-02T11:00:00Z",
                            Some(&pr)
                        ),
                    ]),
                );
                gh.get_ok(&pr_path(REPO, 2), &pr_json(&pr2));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, EVENTS_PART);
        s.expect_line(
            0,
            "ghapi2db.go: Processing 1 PRs, 2 issues (2 with date collisions), manual mode: false - GHA part",
        );
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_events where id > {ARTIFICIAL_BASE} + 1"
            )),
            2
        );
        let id = REPO_ID.to_string();
        assert_eq!(
            repo_ids_written(s),
            vec![
                ("gha_events".to_string(), vec![format!("{id}/{ORG_ID}")]),
                ("gha_issues".to_string(), vec![id.clone()]),
                ("gha_pull_requests".to_string(), vec![id.clone()]),
                ("gha_payloads".to_string(), vec![id.clone()]),
                ("gha_milestones".to_string(), vec![id.clone()]),
                ("gha_issues_labels".to_string(), vec![id.clone()]),
                ("gha_forkees".to_string(), vec![]),
            ]
        );
        // the placeholder keeps only its seeded rows
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_events where repo_id = {PLACEHOLDER_ID}"
            )),
            2
        );
    });
}

#[test]
fn repo_ids_stub_sweep_uses_the_current_id() {
    // Bug 68 on prod: `kubernetes/kubernetes: 0 pull requests with stub rows`
    // while 28k stub rows waited under the real id - the sweep keyed on the
    // placeholder id.
    let sides = check(
        Case::new("b68_stubs", Pass::IssuesPrs)
            .env("GHA2DB_DEBUG", "1")
            .seed(&two_ids_seed())
            .seed(&pr_two_stub_seed())
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/pulls/2", &api_pr_two());
                gh.get_ok("/repos/org/repo/issues/2", &api_issue_two());
                gh.get_ok(&issues_listing_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: 1 pull requests with stub rows"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: org/repo: pull request 2 (8102): upgraded 2 stub rows, issue row attached: true"),
        );
        s.expect_line(
            0,
            &format!("{IP_PREFIX}: upgraded 2 stub rows of 1 pull requests, attached 1 issue rows"),
        );
        s.expect_no_prefix(0, "org/repo: no events, using gha_repos id");
        assert_eq!(
            s.count("select count(*) from gha_pull_requests where created_at < '1900-01-01'"),
            0
        );
        // the attached issue row and the milestone rows carry the real id
        assert_eq!(
            s.column("select distinct dup_repo_id::text from gha_issues where number = 2 union select distinct dup_repo_id::text from gha_milestones order by 1"),
            vec![REPO_ID.to_string()]
        );
    });
}

#[test]
fn repo_ids_restore_uses_the_current_id() {
    // The restore passes stamp the synthetic events with `repoIDs()` too.
    let sides = check(
        Case::new("b68_forks", Pass::Forks)
            .seed(&two_ids_seed())
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/forks",
                    &json!([fork_json(8001, (14, "dave"), "2020-05-03T10:00:00Z", 5)]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db forks restore: processed 1 repos, 1 pages, checked 1, restored 1",
        );
        let id = REPO_ID.to_string();
        assert_eq!(
            repo_ids_written(s),
            vec![
                ("gha_events".to_string(), vec![format!("{id}/{ORG_ID}")]),
                ("gha_issues".to_string(), vec![]),
                ("gha_pull_requests".to_string(), vec![]),
                ("gha_payloads".to_string(), vec![id.clone()]),
                ("gha_milestones".to_string(), vec![]),
                ("gha_issues_labels".to_string(), vec![]),
                ("gha_forkees".to_string(), vec![id.clone()]),
            ]
        );
    });
}

// ---------------------------------------------------------------------------
// Scenarios: repositories renamed (or transferred) on GitHub
// ---------------------------------------------------------------------------
//
// GitHub's API answers always carry the current name of a repository, also
// for objects older than a rename. The heartbeat finds the renames (same id,
// another name): every pass then works under the current name and each
// stored event gets the name the repository had at the event's time (the
// native GH Archive events of the database tell it), the current name when
// nothing else is known.

/// A name the project tracks next to `org`.
const MOVED: &str = "neworg/repo";
/// A name outside the project's rules.
const AWAY: &str = "elsewhere/repo";
const RENAME_WARNING: &str = "WARNING: repo org/repo was renamed to elsewhere/repo (id 500) which is not tracked by project 'test': data is stored under the new name, update the project configuration";
/// The last native event stored under the old name: the rename happened after it.
const LAST_OLD: &str = "2020-05-03T09:30:00Z";

fn rows(v: &[&[&str]]) -> Vec<Vec<String>> {
    v.iter()
        .map(|r| r.iter().map(|c| c.to_string()).collect())
        .collect()
}

fn repo_rows(s: &Side) -> Vec<Vec<String>> {
    s.query("select id, name, coalesce(org_id::text, '-'), coalesce(org_login, '-') from gha_repos order by id, name")
}

fn org_rows(s: &Side) -> Vec<Vec<String>> {
    s.query("select id, login from gha_orgs order by id")
}

/// Events written by the run (everything but the seeded 1000/1001): type,
/// repository name, organization id and time.
fn written_events(s: &Side) -> Vec<Vec<String>> {
    s.query(
        "select type, dup_repo_name, coalesce(org_id::text, '-'), repo_id, created_at from gha_events \
         where id not in (1000, 1001) order by created_at, type",
    )
}

/// The second native event of `org/repo` (the base seed has event 1000 from 2020-02-01).
fn last_old_native() -> String {
    seed_event(1001, "PushEvent", REPO, REPO_ID, (11, "alice"), LAST_OLD)
}

/// The feed events with the organization GitHub reports for the current name.
fn in_org(mut events: Value, id: i64, login: &str) -> Value {
    for ev in events.as_array_mut().unwrap() {
        ev["org"]["id"] = json!(id);
        ev["org"]["login"] = json!(login);
    }
    events
}

/// A renamed repository whose new name the project tracks: every request goes
/// to the new name, the `gha_repos` and `gha_orgs` rows are added like the
/// event writer adds them, nothing is warned about.
#[test]
fn rename_to_a_tracked_name_is_followed_silently() {
    let sides = check(
        Case::new("rn_covered", Pass::Forks)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(&feed_filter_yaml("['org,neworg']", ""))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, MOVED,
                    )
                    .fork(RECENT_TS)
                    .owner(78))]))],
                );
                gh.get_ok("/repos/neworg/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo: renamed to neworg/repo on GitHub");
        s.expect_no_prefix(0, "WARNING: repo ");
        s.expect_line(0, "neworg/repo: no events, using gha_repos id 500");
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", "neworg/repo", "78", "neworg"],
                &["500", "org/repo", "1", "org"]
            ])
        );
        assert_eq!(org_rows(s), rows(&[&["78", "neworg"]]));
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/neworg/repo/forks?")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")),
            "{reqs:?}"
        );
        // the heartbeat still asks under the name the database knows
        assert_eq!(s.graphql_bodies(), vec![hb_query(&[REPO])]);
    });
}

/// The new owner is a user account (or its id is unknown): the `gha_repos`
/// row has no organization and no `gha_orgs` row is written.
#[test]
fn rename_to_a_user_owned_name_has_no_organization() {
    for (name, node) in [
        (
            "rn_user",
            HbNode::new(REPO_ID, "someone/repo")
                .fork(RECENT_TS)
                .owner(90)
                .user_owned(),
        ),
        // an organization without an id in the answer
        (
            "rn_noid",
            HbNode::new(REPO_ID, "someone/repo").fork(RECENT_TS),
        ),
    ] {
        let sides = check(Case::new(name, Pass::Forks).all_repos().setup(move |gh| {
            gql_route(gh, vec![Scripted::ok(&hb_response(&[Ok(node.clone())]))]);
            gh.get_ok("/repos/someone/repo/forks", &json!([]));
        }));
        both(&sides, |s| {
            assert_eq!(
                repo_rows(s),
                rows(&[
                    &["500", "org/repo", "1", "org"],
                    &["500", "someone/repo", "-", "-"]
                ])
            );
            assert!(org_rows(s).is_empty());
            let reqs = s.requests();
            assert!(
                reqs.iter()
                    .any(|r| r.starts_with("GET /repos/someone/repo/forks?")),
                "{reqs:?}"
            );
        });
    }
}

fn away_feed() -> Value {
    in_org(
        feed_watch_events((REPO_ID, AWAY), 9100001, 3, "2020-05-03T10:00:00Z", None),
        79,
        "elsewhere",
    )
}

/// A repository renamed out of the project's rules while its former name is
/// inside: one warning, and the feed is still written (under the new name:
/// the events are newer than everything archived under the old one).
#[test]
fn rename_out_of_the_rules_warns_and_keeps_the_feed() {
    let sides = check(
        Case::new("rn_away", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, AWAY,
                    )
                    .issue(RECENT_TS)
                    .owner(79))]))],
                );
                gh.get_ok(&feed_page_path(AWAY, 1), &away_feed());
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, FEED_FILTER_LINE);
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_line(0, RENAME_WARNING);
        assert_eq!(s.count_prefix(0, "WARNING: repo "), 1);
        s.expect_no_prefix(0, "ghapi2db repo events: elsewhere/repo: outside project");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 3, restored 3",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 0 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(
            written_events(s),
            rows(&[
                &["WatchEvent", AWAY, "79", "500", "2020-05-03T09:58:00Z"],
                &["WatchEvent", AWAY, "79", "500", "2020-05-03T09:59:00Z"],
                &["WatchEvent", AWAY, "79", "500", "2020-05-03T10:00:00Z"],
            ])
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", AWAY, "79", "elsewhere"],
                &["500", "org/repo", "1", "org"]
            ])
        );
        assert_eq!(org_rows(s), rows(&[&["79", "elsewhere"]]));
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")),
            "{reqs:?}"
        );
    });
}

/// The warning does not depend on seeing the rename again: after the first
/// run the new name is the one the database knows (it has the newest native
/// events), and every run still warns - exactly once - until the
/// configuration covers or excludes the name.
#[test]
fn rename_warning_repeats_once_per_run_until_the_configuration_changes() {
    let sides = check(
        Case::new("rn_twice", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .runs(2)
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, AWAY,
                    )
                    .issue(RECENT_TS)
                    .owner(79))]))],
                );
                gh.get_ok(&feed_page_path(AWAY, 1), &away_feed());
            }),
    );
    both(&sides, |s| {
        for run in 0..2 {
            s.expect_line(run, RENAME_WARNING);
            assert_eq!(s.count_prefix(run, "WARNING: repo "), 1);
        }
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_no_line(1, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_line(
            1,
            "ghapi2db scope: 1 repos from gha_repos (1 ids), 1 historical names skipped",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 3, restored 3",
        );
        s.expect_line(
            1,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 3, restored 0",
        );
        // the second heartbeat asks under the new name
        assert_eq!(
            s.graphql_bodies(),
            vec![hb_query(&[REPO]), hb_query(&[AWAY])]
        );
        assert_eq!(written_events(s).len(), 3);
    });
}

/// Every pass of one process works under the new name and the warning is
/// printed once (the heartbeat is evaluated once per process). The license
/// and language passes run before the heartbeat on the names of `gha_repos`;
/// the commits pass keeps reading the rows of the database name.
#[test]
fn rename_warning_is_printed_once_for_all_passes() {
    let sides = check(
        Case::new("rn_all", Pass::All)
            .all_repos()
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .seed(&seed_commit(
                SHA1,
                1000,
                "Alice A",
                "alice@example.com",
                "2020-02-01T10:00:00Z",
            ))
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("mit", "MIT License"),
                );
                gh.get_ok("/repos/org/repo/languages", &json!({"Go": 10}));
                gql_route(
                    gh,
                    vec![
                        Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, AWAY)
                            .issue(RECENT_TS)
                            .pr(RECENT_TS)
                            .pushed(RECENT_TS)
                            .fork(RECENT_TS)
                            .release(RECENT_TS, None)
                            .stars(5)
                            .owner(79))])),
                        Scripted::ok(&gql_page(&[], false, "")),
                    ],
                );
                gh.get_ok(&feed_path(AWAY), &json!([]));
                gh.get_ok(&issues_listing_path(AWAY), &json!([]));
                gh.get_ok(&events_path(AWAY), &json!([]));
                gh.get_ok(&commits_path(AWAY), &json!([]));
                empty_restores(gh, AWAY);
            }),
    );
    both(&sides, |s| {
        assert_eq!(s.count_prefix(0, "WARNING: repo "), 1);
        s.expect_line(0, RENAME_WARNING);
        for line in [
            "ghapi2db repo events: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db issues prs: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db.go: Processing 1 repos (heartbeat: 0 skipped) - GHAPI Events part",
            "ghapi2db.go: Processing 1 repos (heartbeat: 0 skipped) - GHAPI commits part",
            "ghapi2db comments restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db reviews restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db forks restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db releases restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db stars restore: processing 1 repos (heartbeat: 0 skipped), recent date: <recent>",
            "ghapi2db repo stats: processing 1 repos (heartbeat: 0 skipped)",
        ] {
            s.expect_line(0, line);
        }
        // the commits of the repository are still stored under the database name: the commits pass
        // finds them there and lists the commits under the current name
        s.expect_line(0, "GH Commits API calls: 1");
        let reqs = s.requests();
        let old: Vec<&String> = reqs
            .iter()
            .filter(|r| r.contains("/repos/org/repo/"))
            .collect();
        assert_eq!(old.len(), 2, "{reqs:?}");
        assert!(
            old.iter().all(|r| r.contains("/repos/org/repo/license")
                || r.contains("/repos/org/repo/languages")),
            "{reqs:?}"
        );
        for path in [
            "/repos/elsewhere/repo/events?",
            "/repos/elsewhere/repo/issues?",
            "/repos/elsewhere/repo/issues/events?",
            "/repos/elsewhere/repo/commits?",
            "/repos/elsewhere/repo/issues/comments?",
            "/repos/elsewhere/repo/pulls/comments?",
            "/repos/elsewhere/repo/comments?",
            "/repos/elsewhere/repo/pulls?",
            "/repos/elsewhere/repo/forks?",
            "/repos/elsewhere/repo/releases?",
        ] {
            assert!(
                reqs.iter().any(|r| r.starts_with(&format!("GET {path}"))),
                "no {path} in {reqs:?}"
            );
        }
        // the stargazers of the current name
        let bodies = s.graphql_bodies();
        assert_eq!(bodies.len(), 2, "{bodies:?}");
        assert!(
            bodies[1].ends_with(r#""variables":{"o":"elsewhere","r":"repo"}}"#),
            "{}",
            bodies[1]
        );
        // the counters snapshot is written under the current name
        assert_eq!(
            s.query("select dup_repo_name, full_name, stargazers_count from gha_forkees"),
            rows(&[&[AWAY, AWAY, "5"]])
        );
    });
}

/// A repository whose current name is in the project's
/// `GHA2DB_EXCLUDE_REPOS` is skipped by every pass - renamed into the list or
/// listed under its own name - without a warning and without a `gha_repos`
/// row. Also by the passes the heartbeat does not gate (date range mode).
#[test]
fn rename_into_the_exclude_list_stops_every_pass() {
    let yaml = feed_filter_yaml(
        "['org']",
        "    env:\n      GHA2DB_EXCLUDE_REPOS: elsewhere/repo,org/quiet\n",
    );
    let heartbeat = || {
        Scripted::ok(&hb_response(&[
            Ok(HbNode::new(502, "org/kept")
                .issue(RECENT_TS)
                .fork(RECENT_TS)),
            Ok(HbNode::new(501, "org/quiet")
                .issue(RECENT_TS)
                .fork(RECENT_TS)),
            Ok(HbNode::new(REPO_ID, AWAY)
                .issue(RECENT_TS)
                .fork(RECENT_TS)
                .owner(79)),
        ]))
    };
    let seed = format!(
        "{}{}",
        seed_repo(501, "org/quiet", None),
        seed_repo(502, "org/kept", None)
    );
    let sides = check(
        Case::new("rn_excl", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .env("GHA2DB_GHAPISKIPFORKS", "")
            .env("GHA2DB_GHAPISKIPREPOSTATS", "")
            .projects_yaml(&yaml)
            .seed(&seed)
            .setup(move |gh| {
                gql_route(gh, vec![heartbeat()]);
                gh.get_ok(&feed_page_path("org/kept", 1), &json!([]));
                gh.get_ok("/repos/org/kept/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_line(
            0,
            "org/repo: elsewhere/repo is excluded by project 'test' (GHA2DB_EXCLUDE_REPOS), skipping",
        );
        s.expect_line(
            0,
            "org/quiet: org/quiet is excluded by project 'test' (GHA2DB_EXCLUDE_REPOS), skipping",
        );
        s.expect_no_prefix(0, "WARNING: repo ");
        s.expect_line(
            0,
            &heartbeat_line(
                3,
                1,
                "3 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 3, 0, 3, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processing 1 repos (heartbeat: 2 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 2 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processing 1 repos (heartbeat: 2 skipped)",
        );
        // nothing was written for the excluded names
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", "org/repo", "1", "org"],
                &["501", "org/quiet", "1", "org"],
                &["502", "org/kept", "1", "org"]
            ])
        );
        assert!(org_rows(s).is_empty());
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")
                || r.contains("/repos/org/quiet/")
                || r.contains("/repos/elsewhere/")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/kept/forks?")),
            "{reqs:?}"
        );
    });

    // Date range mode: the issue events pass is not gated by the heartbeat, the excluded repositories
    // stay out all the same (the heartbeat of the feed pass is known).
    let sides = check(
        Case::new("rn_excl_dt", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_GHAPISKIPEVENTS", "")
            .env("DTFROM", "2020-01-01 00:00:00")
            .projects_yaml(&yaml)
            .seed(&seed)
            .setup(move |gh| {
                gql_route(gh, vec![heartbeat()]);
                gh.get_ok(&feed_page_path("org/kept", 1), &json!([]));
                gh.get_ok(&events_path("org/kept"), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 1 repos - GHAPI Events part");
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/kept/issues/events?")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")
                || r.contains("/repos/org/quiet/")
                || r.contains("/repos/elsewhere/")),
            "{reqs:?}"
        );
    });
}

/// No name of the renamed repository is tracked by the project (another
/// project's repository, a scope given up long ago): the rename is followed,
/// nothing is warned about and its feed stays unwritten (bug 75).
#[test]
fn rename_without_any_tracked_name_is_silent() {
    let sides = check(
        Case::new("rn_foreign", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .env("GHA2DB_GHAPISKIPFORKS", "")
            .projects_yaml(&feed_filter_yaml("['other']", ""))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, AWAY,
                    )
                    .issue(RECENT_TS)
                    .fork(RECENT_TS)
                    .owner(79))]))],
                );
                gh.get_ok(&feed_page_path(AWAY, 1), &away_feed());
                gh.get_ok("/repos/elsewhere/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_no_prefix(0, "WARNING: repo ");
        s.expect_line(
            0,
            "ghapi2db repo events: elsewhere/repo: outside project 'test' org/repo rules, skipping the feed",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 1 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
        );
        assert!(written_events(s).is_empty());
        let reqs = s.requests();
        assert!(!reqs.iter().any(|r| r.contains("/events?")), "{reqs:?}");
        // the other passes follow the rename
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/elsewhere/repo/forks?")),
            "{reqs:?}"
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", AWAY, "79", "elsewhere"],
                &["500", "org/repo", "1", "org"]
            ])
        );
    });
}

/// A repository whose current owner is in the project's
/// `GHA2DB_EXCLUDE_ORGS` is skipped by every pass - moved into such an
/// organization (the archive organization shape) or living there under its
/// own name, also when the project's rules list that organization - without a
/// warning and without a `gha_repos` row. The names list is checked first
/// (`arch/both` is on both lists). Also by the passes the heartbeat does not
/// gate (date range mode).
#[test]
fn rename_into_an_excluded_org_stops_every_pass() {
    let yaml = feed_filter_yaml(
        "['org,arch']",
        "    env:\n      GHA2DB_EXCLUDE_ORGS: elsewhere,arch\n      GHA2DB_EXCLUDE_REPOS: arch/both\n",
    );
    let heartbeat = || {
        Scripted::ok(&hb_response(&[
            Ok(HbNode::new(503, "arch/both")
                .issue(RECENT_TS)
                .fork(RECENT_TS)),
            Ok(HbNode::new(501, "arch/quiet")
                .issue(RECENT_TS)
                .fork(RECENT_TS)),
            Ok(HbNode::new(502, "org/kept")
                .issue(RECENT_TS)
                .fork(RECENT_TS)),
            Ok(HbNode::new(REPO_ID, AWAY)
                .issue(RECENT_TS)
                .fork(RECENT_TS)
                .owner(79)),
        ]))
    };
    let seed = format!(
        "{}{}{}",
        seed_repo(501, "arch/quiet", None),
        seed_repo(502, "org/kept", None),
        seed_repo(503, "arch/both", None)
    );
    let sides = check(
        Case::new("rn_exorg", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .env("GHA2DB_GHAPISKIPFORKS", "")
            .env("GHA2DB_GHAPISKIPREPOSTATS", "")
            .projects_yaml(&yaml)
            .seed(&seed)
            .setup(move |gh| {
                gql_route(gh, vec![heartbeat()]);
                gh.get_ok(&feed_page_path("org/kept", 1), &json!([]));
                gh.get_ok("/repos/org/kept/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: filter: project 'test': 2 org(s), any repo, 1 excluded repo(s), 2 excluded org(s), exact false, actors filter false",
        );
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_line(
            0,
            "org/repo: elsewhere/repo is excluded by project 'test' (GHA2DB_EXCLUDE_ORGS), skipping",
        );
        s.expect_line(
            0,
            "arch/quiet: arch/quiet is excluded by project 'test' (GHA2DB_EXCLUDE_ORGS), skipping",
        );
        s.expect_line(
            0,
            "arch/both: arch/both is excluded by project 'test' (GHA2DB_EXCLUDE_REPOS), skipping",
        );
        s.expect_no_prefix(0, "WARNING: repo ");
        s.expect_line(
            0,
            &heartbeat_line(
                4,
                1,
                "4 found, 0 not found, 0 moved, 0 unknown, 0 archived",
                [0, 4, 0, 4, 0, 0],
            ),
        );
        s.expect_line(
            0,
            "ghapi2db repo events: processing 1 repos (heartbeat: 3 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 3 skipped), recent date: <recent>",
        );
        s.expect_line(
            0,
            "ghapi2db repo stats: processing 1 repos (heartbeat: 3 skipped)",
        );
        // nothing was written for the repositories of the excluded owners
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", "org/repo", "1", "org"],
                &["501", "arch/quiet", "1", "org"],
                &["502", "org/kept", "1", "org"],
                &["503", "arch/both", "1", "org"]
            ])
        );
        assert!(org_rows(s).is_empty());
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")
                || r.contains("/repos/arch/")
                || r.contains("/repos/elsewhere/")),
            "{reqs:?}"
        );
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/kept/forks?")),
            "{reqs:?}"
        );
    });

    // Date range mode: the issue events pass is not gated by the heartbeat, the repositories of the
    // excluded owners stay out all the same (the heartbeat of the feed pass is known).
    let sides = check(
        Case::new("rn_exorg_dt", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_GHAPISKIPEVENTS", "")
            .env("DTFROM", "2020-01-01 00:00:00")
            .projects_yaml(&yaml)
            .seed(&seed)
            .setup(move |gh| {
                gql_route(gh, vec![heartbeat()]);
                gh.get_ok(&feed_page_path("org/kept", 1), &json!([]));
                gh.get_ok(&events_path("org/kept"), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 1 repos - GHAPI Events part");
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/kept/issues/events?")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")
                || r.contains("/repos/arch/")
                || r.contains("/repos/elsewhere/")),
            "{reqs:?}"
        );
    });
}

/// The former name of the renamed repository is only inside the project's
/// historical scope (`hist_command_line`): the project does not follow that
/// repository any more, so the rename is followed without a warning - on
/// every run - and its feed stays unwritten, like for a repository no name of
/// which was ever tracked.
#[test]
fn rename_from_the_historical_scope_is_silent() {
    let sides = check(
        Case::new("rn_hist", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .env("GHA2DB_GHAPISKIPFORKS", "")
            .runs(2)
            .projects_yaml(&feed_filter_yaml(
                "['neworg']",
                "    hist_command_line: ['neworg,org']\n",
            ))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, AWAY,
                    )
                    .issue(RECENT_TS)
                    .fork(RECENT_TS)
                    .owner(79))]))],
                );
                gh.get_ok(&feed_page_path(AWAY, 1), &away_feed());
                gh.get_ok("/repos/elsewhere/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        for run in 0..2 {
            s.expect_line(run, FEED_FILTER_LINE);
            s.expect_line(run, "org/repo: renamed to elsewhere/repo on GitHub");
            s.expect_no_prefix(run, "WARNING: repo ");
            s.expect_line(
                run,
                "ghapi2db repo events: elsewhere/repo: outside project 'test' org/repo rules, skipping the feed",
            );
            s.expect_line(
                run,
                "ghapi2db repo events: filtered out 1 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
            );
        }
        assert!(written_events(s).is_empty());
        let reqs = s.requests();
        assert!(!reqs.iter().any(|r| r.contains("/events?")), "{reqs:?}");
        // the other passes follow the rename
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/elsewhere/repo/forks?")),
            "{reqs:?}"
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", AWAY, "79", "elsewhere"],
                &["500", "org/repo", "1", "org"]
            ])
        );
    });
}

/// Today's rules decide, also when the project has a historical scope: of two
/// renamed repositories the one whose former name is tracked today gets the
/// warning and keeps its feed, the one whose former name is only in
/// `hist_command_line` gets neither.
#[test]
fn rename_warns_for_todays_scope_only() {
    let sides = check(
        Case::new("rn_today", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(&feed_filter_yaml(
                "['org']",
                "    hist_command_line: ['org,oldorg']\n",
            ))
            .seed(&seed_repo(501, "oldorg/past", None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(501, "elsewhere/past")
                            .issue(RECENT_TS)
                            .owner(79)),
                        Ok(HbNode::new(REPO_ID, AWAY).issue(RECENT_TS).owner(79)),
                    ]))],
                );
                gh.get_ok(&feed_page_path(AWAY, 1), &away_feed());
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, FEED_FILTER_LINE);
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_line(0, "oldorg/past: renamed to elsewhere/past on GitHub");
        s.expect_line(0, RENAME_WARNING);
        assert_eq!(s.count_prefix(0, "WARNING: repo "), 1);
        s.expect_line(
            0,
            "ghapi2db repo events: elsewhere/past: outside project 'test' org/repo rules, skipping the feed",
        );
        s.expect_no_prefix(0, "ghapi2db repo events: elsewhere/repo: outside project");
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 1 repo(s) and 0 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(
            written_events(s),
            rows(&[
                &["WatchEvent", AWAY, "79", "500", "2020-05-03T09:58:00Z"],
                &["WatchEvent", AWAY, "79", "500", "2020-05-03T09:59:00Z"],
                &["WatchEvent", AWAY, "79", "500", "2020-05-03T10:00:00Z"],
            ])
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", AWAY, "79", "elsewhere"],
                &["500", "org/repo", "1", "org"],
                &["501", "elsewhere/past", "79", "elsewhere"],
                &["501", "oldorg/past", "1", "org"]
            ])
        );
        let reqs = s.requests();
        assert!(
            !reqs
                .iter()
                .any(|r| r.contains("/repos/elsewhere/past/") || r.contains("/repos/oldorg/")),
            "{reqs:?}"
        );
    });
}

/// The repository left an owner the project excludes (`GHA2DB_EXCLUDE_ORGS`)
/// for a tracked name: it is processed under the current name, and the feed
/// events older than the move - which get the name of their time - are not
/// written: a name of an excluded owner is never the project's.
#[test]
fn rename_feed_events_under_an_excluded_owner_are_not_written() {
    let sides = check(
        Case::new("rn_feed_exorg", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(&feed_filter_yaml(
                "['org,neworg']",
                "    env:\n      GHA2DB_EXCLUDE_ORGS: org\n",
            ))
            .seed(&last_old_native())
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, MOVED,
                    )
                    .issue(RECENT_TS)
                    .owner(78))]))],
                );
                let star = |id: i64, at: &str| {
                    feed_event(
                        id,
                        "WatchEvent",
                        (REPO_ID, MOVED),
                        (12, "bob"),
                        at,
                        json!({"action": "started"}),
                    )
                };
                gh.get_ok(
                    &feed_page_path(MOVED, 1),
                    &in_org(
                        json!([
                            star(9200005, "2020-05-03T10:00:00Z"),
                            star(9200004, "2020-05-03T09:30:01Z"),
                            star(9200003, LAST_OLD),
                            star(9200002, "2020-05-03T09:00:00Z"),
                            star(9200001, "2020-01-15T00:00:00Z"),
                        ]),
                        78,
                        "neworg",
                    ),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: filter: project 'test': 2 org(s), any repo, 0 excluded repo(s), 1 excluded org(s), exact false, actors filter false",
        );
        s.expect_line(0, "org/repo: renamed to neworg/repo on GitHub");
        s.expect_no_prefix(0, "WARNING: repo ");
        s.expect_no_prefix(0, "org/repo: neworg/repo is excluded");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 5, restored 2",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: filtered out 0 repo(s) and 3 event(s) outside project 'test' org/repo/actor rules",
        );
        assert_eq!(
            written_events(s),
            rows(&[
                &["WatchEvent", MOVED, "78", "500", "2020-05-03T09:30:01Z"],
                &["WatchEvent", MOVED, "78", "500", "2020-05-03T10:00:00Z"],
            ])
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", MOVED, "78", "neworg"],
                &["500", "org/repo", "1", "org"]
            ])
        );
    });
}

/// The new name is already known under another repository id: the passes
/// resolve the id from the name, so the repository keeps its database name
/// (GitHub redirects the requests). The warning is still printed.
#[test]
fn rename_to_a_name_of_another_repository_keeps_the_database_name() {
    let sides = check(
        Case::new("rn_taken", Pass::Forks)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .seed(&seed_repo(777, AWAY, None))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        // the name the database has under id 777 is repository 500 on GitHub
                        Ok(HbNode::new(REPO_ID, AWAY).fork(RECENT_TS).owner(79)),
                        Ok(HbNode::new(REPO_ID, AWAY).fork(RECENT_TS).owner(79)),
                    ]))],
                );
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "WARNING: elsewhere/repo: resolves to elsewhere/repo (id 500) but is tracked as id 777, skipping",
        );
        s.expect_line(0, "org/repo: renamed to elsewhere/repo on GitHub");
        s.expect_line(
            0,
            "elsewhere/repo: known under another repository id, still processed as org/repo",
        );
        s.expect_line(0, RENAME_WARNING);
        s.expect_line(
            0,
            "ghapi2db forks restore: processing 1 repos (heartbeat: 1 skipped), recent date: <recent>",
        );
        assert_eq!(
            repo_rows(s),
            rows(&[&["500", "org/repo", "1", "org"], &["777", AWAY, "1", "org"]])
        );
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/repo/forks?")),
            "{reqs:?}"
        );
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/elsewhere/")),
            "{reqs:?}"
        );
    });
}

/// Without a heartbeat a rename cannot be seen: the legacy scope, the single
/// repository mode and a failed heartbeat keep the database name.
#[test]
fn rename_is_not_followed_without_a_heartbeat() {
    let unchanged = |s: &Side| {
        assert_eq!(repo_rows(s), rows(&[&["500", "org/repo", "1", "org"]]));
        assert!(org_rows(s).is_empty());
        s.expect_no_prefix(0, "WARNING: repo ");
        let reqs = s.requests();
        assert!(
            reqs.iter()
                .any(|r| r.starts_with("GET /repos/org/repo/forks?")),
            "{reqs:?}"
        );
    };
    // legacy scope
    let sides = check(
        Case::new("rn_legacy", Pass::Forks)
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        unchanged(s);
        assert!(s.graphql_bodies().is_empty());
    });
    // single repository mode
    let sides = check(
        Case::new("rn_single", Pass::Forks)
            .all_repos()
            .env("REPO", REPO)
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .setup(|gh| {
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        unchanged(s);
        assert!(s.graphql_bodies().is_empty());
    });
    // the heartbeat fails
    let sides = check(
        Case::new("rn_hb500", Pass::Forks)
            .all_repos()
            .projects_yaml(&feed_filter_yaml("['org']", ""))
            .setup(|gh| {
                gql_route(gh, vec![Scripted::raw(500, "text/plain", "boom")]);
                gh.get_ok("/repos/org/repo/forks", &json!([]));
            }),
    );
    both(&sides, |s| {
        unchanged(s);
        s.expect_line(
            0,
            &heartbeat_line(
                1,
                1,
                "0 found, 0 not found, 0 moved, 1 unknown, 0 archived",
                [0, 0, 0, 0, 0, 0],
            ),
        );
    });
}

/// The feed carries the current name on every event: the events older than
/// the rename are stored under the old name (and its organization) like
/// their GH Archive copies, the later ones under the new name. An event the
/// database already has under the old name is no "event id collision".
#[test]
fn rename_feed_events_get_the_name_of_their_time() {
    let sides = check(
        Case::new("rn_feed", Pass::RepoEvents)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .projects_yaml(&feed_filter_yaml("['org,neworg']", ""))
            .seed(&last_old_native())
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, MOVED)
                        .issue(RECENT_TS)
                        .owner(78))]))],
                );
                let star = |id: i64, at: &str| {
                    feed_event(
                        id,
                        "WatchEvent",
                        (REPO_ID, MOVED),
                        (12, "bob"),
                        at,
                        json!({"action": "started"}),
                    )
                };
                gh.get_ok(
                    &feed_page_path(MOVED, 1),
                    &in_org(
                        json!([
                            star(9200005, "2020-05-03T10:00:00Z"),
                            star(9200004, "2020-05-03T09:30:01Z"),
                            // the archived event itself, as the feed shows it now
                            feed_event(
                                1001,
                                "PushEvent",
                                (REPO_ID, MOVED),
                                (11, "alice"),
                                LAST_OLD,
                                json!({"push_id": 1, "size": 0, "distinct_size": 0, "ref": "refs/heads/main", "head": SHA1, "before": SHA2, "commits": []}),
                            ),
                            star(9200003, LAST_OLD),
                            star(9200002, "2020-05-03T09:00:00Z"),
                            star(9200001, "2020-01-15T00:00:00Z"),
                        ]),
                        78,
                        "neworg",
                    ),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_no_prefix(0, "WARNING: repo ");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 6, restored 5",
        );
        assert_eq!(
            s.lines(0)
                .iter()
                .filter(|l| l.contains("event id collision"))
                .count(),
            0,
            "{:#?}",
            s.lines(0)
        );
        assert_eq!(
            written_events(s),
            rows(&[
                // older than every archived event: the oldest known name
                &["WatchEvent", REPO, "1", "500", "2020-01-15T00:00:00Z"],
                &["WatchEvent", REPO, "1", "500", "2020-05-03T09:00:00Z"],
                // the very second of the last event under the old name
                &["WatchEvent", REPO, "1", "500", "2020-05-03T09:30:00Z"],
                &["WatchEvent", MOVED, "78", "500", "2020-05-03T09:30:01Z"],
                &["WatchEvent", MOVED, "78", "500", "2020-05-03T10:00:00Z"],
            ])
        );
        assert_eq!(
            repo_rows(s),
            rows(&[
                &["500", MOVED, "78", "neworg"],
                &["500", "org/repo", "1", "org"]
            ])
        );
        assert_eq!(org_rows(s), rows(&[&["1", "org"], &["78", "neworg"]]));
    });
}

/// The restore passes with a range that reaches behind the rename: comments,
/// reviews, forks and releases older than the rename are stored under the old
/// name, the later ones under the new name - and a comment or review under
/// the new name still finds its issue or pull request stored under the old.
#[test]
fn rename_restored_objects_get_the_name_of_their_time() {
    let sides = check(
        Case::new("rn_restore", Pass::Comments)
            .all_repos()
            .env("GHA2DB_GHAPISKIPREVIEWS", "")
            .env("GHA2DB_GHAPISKIPFORKS", "")
            .env("GHA2DB_GHAPISKIPRELEASES", "")
            .seed(&last_old_native())
            .seed(&issue_and_pr_seed())
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, MOVED,
                    )
                    .issue(RECENT_TS)
                    .pr(RECENT_TS)
                    .fork(RECENT_TS)
                    .release(RECENT_TS, None)
                    .owner(78))]))],
                );
                gh.get_ok(
                    &issue_comments_path(MOVED),
                    &json!([
                        issue_comment_json(
                            90001,
                            1,
                            (11, "alice"),
                            "2020-05-03T09:00:00Z",
                            None,
                            "Before"
                        ),
                        issue_comment_json(
                            90002,
                            1,
                            (12, "bob"),
                            "2020-05-03T10:00:00Z",
                            None,
                            "After"
                        ),
                    ]),
                );
                gh.get_ok(
                    &review_comments_path(MOVED),
                    &json!([
                        review_comment_json(
                            91001,
                            2,
                            (11, "alice"),
                            "2020-05-03T09:05:00Z",
                            "Before",
                            None
                        ),
                        review_comment_json(
                            91002,
                            2,
                            (12, "bob"),
                            "2020-05-03T10:05:00Z",
                            "After",
                            None
                        ),
                    ]),
                );
                gh.get_ok(
                    &commit_comments_path(MOVED),
                    &json!([
                        commit_comment_json(92001, (11, "alice"), "2020-05-03T09:06:00Z", "Before"),
                        commit_comment_json(92002, (12, "bob"), "2020-05-03T10:06:00Z", "After"),
                    ]),
                );
                gh.get_ok(
                    "/repos/neworg/repo/pulls",
                    &json!([pr_list_json(2, "2020-05-03T12:00:00Z")]),
                );
                gh.get_ok(
                    "/repos/neworg/repo/pulls/2/reviews",
                    &json!([
                        review_json(
                            95001,
                            (11, "alice"),
                            "2020-05-03T09:10:00Z",
                            "APPROVED",
                            Some("Before")
                        ),
                        review_json(
                            95002,
                            (12, "bob"),
                            "2020-05-03T10:10:00Z",
                            "COMMENTED",
                            Some("After")
                        ),
                    ]),
                );
                gh.get_ok(
                    "/repos/neworg/repo/forks",
                    &json!([
                        fork_json(8002, (14, "dave"), "2020-05-03T10:20:00Z", 0),
                        fork_json(8001, (15, "erin"), "2020-05-03T09:20:00Z", 0),
                    ]),
                );
                gh.get_ok(
                    "/repos/neworg/repo/releases",
                    &json!([
                        release_json(
                            6002,
                            "v2",
                            "2020-05-03T10:25:00Z",
                            Some("2020-05-03T10:25:00Z"),
                            vec![]
                        ),
                        release_json(
                            6001,
                            "v1",
                            "2020-05-03T09:25:00Z",
                            Some("2020-05-03T09:25:00Z"),
                            vec![]
                        ),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            written_events(s),
            rows(&[
                &[
                    "IssueCommentEvent",
                    REPO,
                    "1",
                    "500",
                    "2020-05-03T09:00:00Z"
                ],
                &[
                    "PullRequestReviewCommentEvent",
                    REPO,
                    "1",
                    "500",
                    "2020-05-03T09:05:00Z"
                ],
                &[
                    "CommitCommentEvent",
                    REPO,
                    "1",
                    "500",
                    "2020-05-03T09:06:00Z"
                ],
                &[
                    "PullRequestReviewEvent",
                    REPO,
                    "1",
                    "500",
                    "2020-05-03T09:10:00Z"
                ],
                &["ForkEvent", REPO, "1", "500", "2020-05-03T09:20:00Z"],
                &["ReleaseEvent", REPO, "1", "500", "2020-05-03T09:25:00Z"],
                &[
                    "IssueCommentEvent",
                    MOVED,
                    "78",
                    "500",
                    "2020-05-03T10:00:00Z"
                ],
                &[
                    "PullRequestReviewCommentEvent",
                    MOVED,
                    "78",
                    "500",
                    "2020-05-03T10:05:00Z"
                ],
                &[
                    "CommitCommentEvent",
                    MOVED,
                    "78",
                    "500",
                    "2020-05-03T10:06:00Z"
                ],
                &[
                    "PullRequestReviewEvent",
                    MOVED,
                    "78",
                    "500",
                    "2020-05-03T10:10:00Z"
                ],
                &["ForkEvent", MOVED, "78", "500", "2020-05-03T10:20:00Z"],
                &["ReleaseEvent", MOVED, "78", "500", "2020-05-03T10:25:00Z"],
            ])
        );
        // the issue (7001) and the pull request (7102) are stored under the old name only
        assert_eq!(
            s.query(
                "select dup_type, dup_repo_name, coalesce(issue_id::text, '-'), coalesce(pull_request_id::text, '-') \
                 from gha_payloads where dup_type in ('IssueCommentEvent', 'PullRequestReviewCommentEvent', \
                 'PullRequestReviewEvent') order by dup_created_at"
            ),
            rows(&[
                &["IssueCommentEvent", REPO, "7001", "-"],
                &["PullRequestReviewCommentEvent", REPO, "-", "7102"],
                &["PullRequestReviewEvent", REPO, "-", "7102"],
                &["IssueCommentEvent", MOVED, "7001", "-"],
                &["PullRequestReviewCommentEvent", MOVED, "-", "7102"],
                &["PullRequestReviewEvent", MOVED, "-", "7102"],
            ])
        );
        // every dup_repo_name of the dependent rows follows its event
        assert_eq!(
            s.query(
                "select count(*) from gha_comments c, gha_events e where e.id = c.event_id and e.dup_repo_name != c.dup_repo_name"
            ),
            rows(&[&["0"]])
        );
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")),
            "{reqs:?}"
        );
    });
}

/// Issue and pull request events on both sides of the rename: the synthetic
/// `opened`/`closed` events of the listing and the issue events of the
/// events pass each get the name of their own time.
#[test]
fn rename_issue_events_get_the_name_of_their_time() {
    let sides = check(
        Case::new("rn_issues", Pass::IssuesPrs)
            .all_repos()
            .env("GHA2DB_GHAPISKIPEVENTS", "")
            .seed(&last_old_native())
            .seed(&issue_and_pr_seed())
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[Ok(HbNode::new(
                        REPO_ID, MOVED,
                    )
                    .issue(RECENT_TS)
                    .owner(78))]))],
                );
                // an issue the database does not know: opened before the rename, closed after it
                gh.get_ok(
                    &issues_listing_page_path(MOVED, 1),
                    &json!([api_issue_closed(
                        api_issue(
                            7003,
                            3,
                            (11, "alice"),
                            "Unknown issue",
                            "Please fix",
                            "2020-05-03T09:00:00Z",
                            false
                        ),
                        "2020-05-03T10:00:00Z",
                        Some((12, "bob"))
                    )]),
                );
                // issue 1 (known): labeled before the rename, closed after it
                let issue = IssueSpec::new(7001, 1).repo(MOVED);
                gh.get_ok(
                    &events_path(MOVED),
                    &json!([
                        issue_event(
                            60002,
                            Some("closed"),
                            (12, "bob"),
                            "2020-05-03T10:30:00Z",
                            Some(&issue.clone().state("closed"))
                        ),
                        issue_event(
                            60001,
                            Some("labeled"),
                            (11, "alice"),
                            "2020-05-03T09:15:00Z",
                            Some(&issue)
                        ),
                    ]),
                );
            }),
    );
    both(&sides, |s| {
        // the synthetic events of the listing (IssuesEvent) and the issue events of the events pass
        // (stored with the timeline type) - each under the name of its own time
        assert_eq!(
            written_events(s),
            rows(&[
                &["IssuesEvent", REPO, "1", "500", "2020-05-03T09:00:00Z"],
                &["labeled", REPO, "1", "500", "2020-05-03T09:15:00Z"],
                &["IssuesEvent", MOVED, "78", "500", "2020-05-03T10:00:00Z"],
                &["closed", MOVED, "78", "500", "2020-05-03T10:30:00Z"],
            ])
        );
        // the issue rows written with those events carry the same names
        assert_eq!(
            s.query(
                "select i.dup_repo_name, e.dup_repo_name, e.repo_id, coalesce(e.org_id::text, '-') from gha_issues i, gha_events e \
                 where e.id = i.event_id and i.id = 7001 and e.id >= 281474976710656 order by i.dup_repo_name"
            ),
            rows(&[
                &[MOVED, MOVED, "500", "78"],
                &[REPO, REPO, "500", "1"],
            ])
        );
        let reqs = s.requests();
        assert!(
            !reqs.iter().any(|r| r.contains("/repos/org/repo/")),
            "{reqs:?}"
        );
    });
}

/// Stars have no id of their own: one stored under the old name is found
/// under the repository id and not restored again under the new name - on
/// this run and on the next one.
#[test]
fn rename_stars_are_restored_once_under_either_name() {
    let old_star = devstatscode::restore::negative_artificial_id(&[
        "WatchEvent",
        "14",
        REPO,
        "2020-05-03 10:00:00",
    ]);
    let sides = check(
        Case::new("rn_stars", Pass::Stars)
            .all_repos()
            .runs(2)
            .seed(&last_old_native())
            // dave's star, restored earlier under the name the database had (after the rename)
            .seed(&seed_event(
                old_star,
                "WatchEvent",
                REPO,
                REPO_ID,
                (14, "dave"),
                "2020-05-03T10:00:00Z",
            ))
            .setup(|gh| {
                let heartbeat = Scripted::ok(&hb_response(&[Ok(HbNode::new(REPO_ID, MOVED)
                    .stars(3)
                    .owner(78))]));
                let page = Scripted::ok(&gql_page(
                    &[
                        ("2020-05-03T09:00:00Z", "frank", 16),
                        ("2020-05-03T10:00:00Z", "dave", 14),
                        ("2020-05-03T10:05:00Z", "erin", 15),
                    ],
                    false,
                    "",
                ));
                gql_route(gh, vec![heartbeat.clone(), page.clone(), heartbeat, page]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 3, restored 2",
        );
        s.expect_line(
            1,
            "ghapi2db stars restore: processed 1 repos, 1 pages, checked 3, restored 0",
        );
        assert_eq!(
            s.query(
                "select dup_actor_login, dup_repo_name, coalesce(org_id::text, '-'), created_at from gha_events \
                 where type = 'WatchEvent' order by created_at"
            ),
            rows(&[
                // older than the rename: the old name
                &["frank", REPO, "1", "2020-05-03T09:00:00Z"],
                // already stored under the old name: left alone
                &["dave", REPO, "1", "2020-05-03T10:00:00Z"],
                // newer than the rename: the new name
                &["erin", MOVED, "78", "2020-05-03T10:05:00Z"],
            ])
        );
        // the stargazers are asked under the current name
        let bodies = s.graphql_bodies();
        assert_eq!(bodies.len(), 4, "{bodies:?}");
        assert!(
            bodies[1].ends_with(r#""variables":{"o":"neworg","r":"repo"}}"#),
            "{}",
            bodies[1]
        );
    });
}

/// A renamed repository without archived events: nothing tells an older
/// name, everything is stored under GitHub's current name.
#[test]
fn rename_without_archived_events_uses_the_current_name() {
    let sides = check(
        Case::new("rn_nonative", Pass::Comments)
            .all_repos()
            .env("GHA2DB_DEBUG", "1")
            .seed(&seed_repo(510, "org/art", None))
            // only an API-restored (artificial) event under the old name
            .seed(&seed_event(
                ARTIFICIAL_BASE + 5,
                "IssueCommentEvent",
                "org/art",
                510,
                (11, "alice"),
                "2020-04-01T10:00:00Z",
            ))
            .setup(|gh| {
                gql_route(
                    gh,
                    vec![Scripted::ok(&hb_response(&[
                        Ok(HbNode::new(510, "neworg/art").issue(RECENT_TS).owner(78)),
                        Ok(HbNode::new(REPO_ID, REPO)),
                    ]))],
                );
                gh.get_ok(
                    &issue_comments_path("neworg/art"),
                    &json!([issue_comment_json(
                        90001,
                        1,
                        (12, "bob"),
                        "2020-03-01T10:00:00Z",
                        None,
                        "Older than everything"
                    )]),
                );
                gh.get_ok(&review_comments_path("neworg/art"), &json!([]));
                gh.get_ok(&commit_comments_path("neworg/art"), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/art: renamed to neworg/art on GitHub");
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 1, restored 1",
        );
        assert_eq!(
            s.query(
                "select dup_repo_name, coalesce(org_id::text, '-'), repo_id from gha_events where created_at = '2020-03-01 10:00:00'"
            ),
            rows(&[&["neworg/art", "78", "510"]])
        );
    });
}

// ---------------------------------------------------------------------------
// GitHub API failures: tried again, reported, never a silent exit with status 0
// ---------------------------------------------------------------------------

/// The final line of a run that lost GitHub API calls.
fn lost_calls(n: usize, what: &str) -> String {
    format!(
        "ghapi2db: {n} GitHub API call(s) failed after all retries, the data may be incomplete: {what}"
    )
}

/// How many lines start with `prefix` and end with `suffix`.
fn count_lines(s: &Side, prefix: &str, suffix: &str) -> usize {
    s.lines(0)
        .iter()
        .filter(|l| l.starts_with(prefix) && l.ends_with(suffix))
        .count()
}

#[test]
fn events_503_recovers_on_the_next_try() {
    // The provisioning of 2026-12-04: GitHub answered 503 once in the middle of the events pass
    // (`pulls/195`), the tool ended with status 0 and the whole history of issue events was lost
    let pr = IssueSpec::new(7002, 2).pr();
    let pr_b = pr.clone();
    let sides = check(
        Case::new("ev_503_ok", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                gh.get(
                    &events_path(REPO),
                    vec![
                        Scripted::error(503, "Service Unavailable"),
                        Scripted::ok(&json!([issue_event(
                            5002,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&pr)
                        )])),
                    ],
                );
                gh.get(
                    &pr_path(REPO, 2),
                    vec![
                        Scripted::error(504, "We couldn't respond to your request in time"),
                        Scripted::ok(&pr_json(&pr_b)),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(0, "Server Error (Issues.ListRepositoryEvents) for "),
            1
        );
        assert_eq!(
            count_lines(
                s,
                "Recovered (Issues.ListRepositoryEvents) for {Repo: org/repo, ",
                " after 1 retries"
            ),
            1
        );
        assert_eq!(
            s.count_prefix(
                0,
                "Server Error (PullRequests.Get) for {Repo: org/repo, Number: 2, IssueID: 7002, "
            ),
            1
        );
        assert_eq!(
            count_lines(
                s,
                "Recovered (PullRequests.Get) for {Repo: org/repo, Number: 2, IssueID: 7002, ",
                " after 1 retries"
            ),
            1
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 4");
        // nothing is missing and the run is a clean one
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 1);
        s.expect_no_prefix(0, "Error: ");
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
}

#[test]
fn events_pr_failure_keeps_the_other_events() {
    // A pull request that cannot be read after all retries used to end its repository: the
    // events after it (and all the older pages) were lost. Now only that pull request is left
    // out, the run says so and ends with status 3.
    let pr2 = IssueSpec::new(7002, 2).pr();
    let issue3 = IssueSpec::new(7003, 3);
    let pr4 = IssueSpec::new(7004, 4).pr();
    let pr4_b = pr4.clone();
    let sides = check(
        Case::new("ev_pr_lost", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5002,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&pr2)
                        ),
                        issue_event(
                            5003,
                            Some("labeled"),
                            (11, "alice"),
                            "2020-05-01T09:00:00Z",
                            Some(&issue3)
                        ),
                        issue_event(
                            5004,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T08:00:00Z",
                            Some(&pr4)
                        ),
                    ]),
                );
                gh.get(
                    &pr_path(REPO, 2),
                    vec![Scripted::error(503, "Service Unavailable")],
                );
                gh.get_ok(&pr_path(REPO, 4), &pr_json(&pr4_b));
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(
                0,
                "Error: getting the PR failed 2 times, its events are kept: {Repo: org/repo, Number: 2, IssueID: 7002, "
            ),
            1
        );
        s.expect_no_prefix(0, "Error: GetRateLimit call failed");
        // events 1 + pull request 2 twice + pull request 4 once
        s.expect_line(0, "GH Repo Events/PRs API calls: 4");
        assert_eq!(
            s.column("select id::text from gha_issues order by id"),
            vec!["7002".to_string(), "7003".to_string(), "7004".to_string()]
        );
        assert_eq!(
            s.column("select number::text from gha_pull_requests order by number"),
            vec!["4".to_string()]
        );
        s.expect_line(0, &lost_calls(1, "org/repo pull request 2"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_an_unreadable_pr_is_asked_for_once() {
    // A pull request usually has many events. When it cannot be read it is asked for once in a
    // run, not once for each of its events (found with real data: the events of one pull
    // request used up the limit of ten lost calls, 34 seconds each).
    let pr = IssueSpec::new(7002, 2).pr();
    let sides = check(
        Case::new("ev_pr_once", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([
                        issue_event(
                            5002,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(&pr)
                        ),
                        issue_event(
                            5003,
                            Some("labeled"),
                            (11, "alice"),
                            "2020-05-01T09:00:00Z",
                            Some(&pr)
                        ),
                        issue_event(
                            5004,
                            Some("reopened"),
                            (11, "alice"),
                            "2020-05-01T08:00:00Z",
                            Some(&pr)
                        ),
                    ]),
                );
                gh.get(
                    &pr_path(REPO, 2),
                    vec![Scripted::error(503, "Service Unavailable")],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(
                0,
                "Server Error (PullRequests.Get) for {Repo: org/repo, Number: 2, IssueID: 7002, "
            ),
            2
        );
        assert_eq!(
            s.count_prefix(
                0,
                "Error: getting the PR failed 2 times, its events are kept: "
            ),
            1
        );
        // the events once, the pull request twice (not twice for each of its three events)
        s.expect_line(0, "GH Repo Events/PRs API calls: 3");
        assert_eq!(
            s.requests()
                .iter()
                .filter(|r| r.starts_with("GET /repos/org/repo/pulls/2 "))
                .count(),
            2
        );
        assert!(s.count("select count(*) from gha_issues") >= 1);
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 0);
        s.expect_line(0, &lost_calls(1, "org/repo pull request 2"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_one_repository_fails_the_others_are_synced() {
    let issue = IssueSpec::new(7003, 3);
    let sides = check(
        Case::new("ev_other_repo", Pass::Events)
            .unordered()
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .seed(&seed_event(
                1100,
                "PushEvent",
                "org/bad",
                700,
                (11, "alice"),
                "2020-02-02T10:00:00Z",
            ))
            .setup(move |gh| {
                gh.get(
                    &events_path("org/bad"),
                    vec![Scripted::error(503, "Service Unavailable")],
                );
                gh.get_ok(
                    &events_path(REPO),
                    &json!([issue_event(
                        5003,
                        Some("labeled"),
                        (11, "alice"),
                        "2020-05-01T09:00:00Z",
                        Some(&issue)
                    )]),
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "ghapi2db.go: Processing 2 repos - GHAPI Events part");
        assert_eq!(
            s.count_prefix(
                0,
                "Server Error (Issues.ListRepositoryEvents) for {Repo: org/bad, "
            ),
            2
        );
        assert_eq!(
            s.count_prefix(
                0,
                "Error: GetRateLimit call failed 2 times while getting events, aborting"
            ),
            1
        );
        // the other repository is synced
        assert_eq!(
            s.column("select id::text from gha_issues order by id"),
            vec!["7003".to_string()]
        );
        s.expect_line(0, &lost_calls(1, "org/bad issue events"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_transport_and_unknown_errors_are_tried_again() {
    // no answer at all (the connection is closed on every try): tried again, then reported.
    // (A single closed connection never reaches the tool: the HTTP clients repeat such a
    // request themselves, and not the same number of times in Go and in Rust. The recovery
    // after one is covered by the unit tests of both languages.)
    let sides = check(
        Case::new("ev_hangup", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .loose("Network error (Issues.ListRepositoryEvents) for ")
            .setup(|gh| {
                gh.get(&events_path(REPO), vec![Scripted::hangup()]);
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(
                0,
                "Network error (Issues.ListRepositoryEvents) for {Repo: org/repo, "
            ),
            2
        );
        s.expect_no_prefix(0, "<bin> error: ");
        s.expect_line(
            0,
            "Error: GetRateLimit call failed 2 times while getting events, aborting",
        );
        s.expect_line(0, &lost_calls(1, "org/repo issue events"));
        assert_eq!(s.code(0), Some(3));
    });
    // "202 Accepted, try again later" is such an error too
    let sides = check(
        Case::new("ev_202_ok", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &events_path(REPO),
                    vec![Scripted::accepted(), Scripted::ok(&json!([]))],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            count_lines(
                s,
                "API error (Issues.ListRepositoryEvents) for {Repo: org/repo, ",
                ": *github.AcceptedError:job scheduled on GitHub side; try again later"
            ),
            1
        );
        s.expect_no_prefix(0, "<bin> error: ");
        assert_eq!(s.code(0), Some(0));
    });
    // an answer the tool has no rule for, on every try: reported, no exit in the middle
    let sides = check(
        Case::new("ev_422", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &events_path(REPO),
                    vec![Scripted::error(422, "Validation Failed")],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            count_lines(
                s,
                "API error (Issues.ListRepositoryEvents) for {Repo: org/repo, ",
                ": *github.ErrorResponse:GET <api>/repos/org/repo/issues/events?per_page=100: 422 Validation Failed []"
            ),
            2
        );
        s.expect_line(
            0,
            "Error: GetRateLimit call failed 2 times while getting events, aborting",
        );
        s.expect_line(0, "GH Repo Events/PRs API calls: 2");
        s.expect_line(0, &lost_calls(1, "org/repo issue events"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn commits_503_recovers_on_the_next_try() {
    let sides = check(
        Case::new("cm_503_ok", Pass::Commits)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .seed(&commits_seed())
            .setup(|gh| {
                gh.get(
                    &commits_path(REPO),
                    vec![
                        Scripted::error(503, "Service Unavailable"),
                        Scripted::ok(&json!([])),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(0, "Server Error (Repositories.ListCommits) for org/repo: "),
            1
        );
        s.expect_line(
            0,
            "Recovered (Repositories.ListCommits) for org/repo after 1 retries",
        );
        s.expect_no_prefix(0, "Error: ");
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
}

#[test]
fn restore_503_recovers_on_the_next_try() {
    let comment = || {
        json!([issue_comment_json(
            90001,
            1,
            (11, "alice"),
            "2020-05-01T10:00:00Z",
            None,
            "after the retry"
        )])
    };
    // an HTTP 503, then the page
    let sides = check(
        Case::new("rc_503_ok", Pass::Comments)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![
                        Scripted::error(503, "Service Unavailable"),
                        Scripted::ok(&comment()),
                    ],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo issue comments: status 503, retry 1/2");
        s.expect_line(0, "org/repo issue comments: recovered after 1 retries");
        s.expect_no_prefix(0, "org/repo issue comments: giving up");
        assert_eq!(s.count("select count(*) from gha_comments"), 1);
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
    // a 422 is no server error: skipped at once, as before, and no lost call
    let sides = check(
        Case::new("rc_422", Pass::Comments)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![Scripted::error(422, "Validation Failed")],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo issue comments: status 422, skipping");
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
}

#[test]
fn a_failed_pass_does_not_stop_the_others() {
    // The events pass loses its only repository (503 on every try): every later pass still runs
    // (the comments pass restores a comment), the final line names what was lost, status 3
    let sides = check(
        Case::new("all_503", Pass::All)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get_ok(
                    "/repos/org/repo/license",
                    &license_json("mit", "MIT License"),
                );
                gh.get_ok("/repos/org/repo/languages", &json!({"Go": 10}));
                gh.get_ok(&feed_path(REPO), &json!([]));
                gh.get_ok(&issues_listing_path(REPO), &json!([]));
                gh.get(
                    &events_path(REPO),
                    vec![Scripted::error(503, "Service Unavailable")],
                );
                gh.get_ok(&commits_path(REPO), &json!([]));
                empty_restores(gh, REPO);
                gh.get_ok(
                    &issue_comments_path(REPO),
                    &json!([issue_comment_json(
                        90001,
                        1,
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        None,
                        "restored after the failed pass"
                    )]),
                );
                gql_route(gh, vec![Scripted::ok(&gql_page(&[], false, ""))]);
                gh.get_ok("/repos/org/repo", &repo_json(REPO_ID, REPO, 77, [5, 2, 4]));
            }),
    );
    both(&sides, |s| {
        let lines = s.lines(0);
        let pos = |prefix: &str| {
            lines
                .iter()
                .position(|l| l.starts_with(prefix))
                .unwrap_or_else(|| panic!("no {prefix:?} in {lines:#?}"))
        };
        let order = [
            pos("ghapi2db.go: Processing 1 repos - GHAPI Events part"),
            pos("Error: GetRateLimit call failed 2 times while getting events, aborting"),
            pos("ghapi2db.go: Processing 1 repos - GHAPI commits part"),
            pos("ghapi2db comments restore: processing 1 repos"),
            pos("ghapi2db reviews restore: processing 1 repos"),
            pos("ghapi2db forks restore: processing 1 repos"),
            pos("ghapi2db releases restore: processing 1 repos"),
            pos("ghapi2db stars restore: processing 1 repos"),
            pos("ghapi2db repo stats: processing 1 repos"),
            pos("Time: "),
            pos("ghapi2db: 1 GitHub API call(s) failed after all retries"),
        ];
        assert!(order.windows(2).all(|w| w[0] < w[1]), "{lines:#?}");
        assert_eq!(
            lines.last().map(String::as_str),
            Some(lost_calls(1, "org/repo issue events").as_str())
        );
        assert_eq!(s.count("select count(*) from gha_comments"), 1);
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn events_the_status_decides_not_the_number_in_the_url() {
    // Production, 2026-12-01: a 503 for `pulls/30108` was reported as "Moved Permanently",
    // because that rule looks for "301" in the whole error text and the text names the URL.
    // The HTTP status of the answer decides now: a 503 is a server error whatever the URL is.
    let pr = IssueSpec::new(7005, 30108).pr();
    let pr_b = pr.clone();
    let sides = check(
        Case::new("ev_301_503", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([issue_event(
                        5005,
                        Some("closed"),
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        Some(&pr)
                    )]),
                );
                gh.get(
                    &pr_path(REPO, 30108),
                    vec![Scripted::error(503, ""), Scripted::ok(&pr_json(&pr_b))],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            s.count_prefix(
                0,
                "Server Error (PullRequests.Get) for {Repo: org/repo, Number: 30108, IssueID: 7005, "
            ),
            1
        );
        assert_eq!(
            count_lines(
                s,
                "Recovered (PullRequests.Get) for {Repo: org/repo, Number: 30108, IssueID: 7005, ",
                " after 1 retries"
            ),
            1
        );
        s.expect_no_prefix(0, "Moved Permanently (");
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 1);
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
    // "401 Bad credentials" for the same pull request on every try: an error the tool has no
    // rule for (not a moved repository), tried again with the pauses, then reported
    let pr = IssueSpec::new(7005, 30108).pr();
    let sides = check(
        Case::new("ev_301_401", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([issue_event(
                        5005,
                        Some("closed"),
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        Some(&pr)
                    )]),
                );
                gh.get(
                    &pr_path(REPO, 30108),
                    vec![Scripted::error(401, "Bad credentials")],
                );
            }),
    );
    both(&sides, |s| {
        assert_eq!(
            count_lines(
                s,
                "API error (PullRequests.Get) for {Repo: org/repo, Number: 30108, IssueID: 7005, ",
                ": *github.ErrorResponse:GET <api>/repos/org/repo/pulls/30108: 401 Bad credentials []"
            ),
            2
        );
        s.expect_no_prefix(0, "Moved Permanently (");
        assert_eq!(
            s.count_prefix(
                0,
                "Error: getting the PR failed 2 times, its events are kept: {Repo: org/repo, Number: 30108, IssueID: 7005, "
            ),
            1
        );
        // the issue part of the event is stored, the pull request is not
        assert_eq!(s.count("select count(*) from gha_issues"), 1);
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 0);
        s.expect_line(0, &lost_calls(1, "org/repo pull request 30108"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn restore_401_is_tried_again() {
    // GitHub answers "401 Bad credentials" for a good token now and then (production: twice in
    // a week); the next try uses another token
    let sides = check(
        Case::new("rc_401_ok", Pass::Comments)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![
                        Scripted::error(401, "Bad credentials"),
                        Scripted::ok(&json!([issue_comment_json(
                            90001,
                            1,
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            None,
                            "after the retry"
                        )])),
                    ],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo issue comments: status 401, retry 1/2");
        s.expect_line(0, "org/repo issue comments: recovered after 1 retries");
        assert_eq!(s.count("select count(*) from gha_comments"), 1);
        s.expect_no_prefix(0, "ghapi2db: ");
        assert_eq!(s.code(0), Some(0));
    });
    // on every try: given up and reported, the other listings of the repository still run
    let sides = check(
        Case::new("rc_401", Pass::Comments)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &issue_comments_path(REPO),
                    vec![Scripted::error(401, "Bad credentials")],
                );
                gh.get_ok(&review_comments_path(REPO), &json!([]));
                gh.get_ok(&commit_comments_path(REPO), &json!([]));
            }),
    );
    both(&sides, |s| {
        s.expect_line(0, "org/repo issue comments: status 401, retry 1/2");
        s.expect_line(0, "org/repo issue comments: status 401, retry 2/2");
        s.expect_line(0, "org/repo issue comments: giving up after 2 retries");
        s.expect_no_prefix(0, "org/repo issue comments: status 401, skipping");
        s.expect_line(0, &lost_calls(1, "org/repo issue comments"));
        assert_eq!(s.code(0), Some(3));
    });
}

#[test]
fn after_ten_lost_calls_a_failing_call_is_not_tried_again() {
    // GitHub does not answer (503 for every call after the first page of the events): the
    // first ten calls are tried again as usual, then the tool stops spending time on retries.
    // Every call is still made once and every lost call is counted. (One repository: Go takes
    // the repositories in the order of a map, the calls of one repository have a fixed order.)
    let prs: Vec<IssueSpec> = (1..=11).map(|n| IssueSpec::new(7100 + n, n).pr()).collect();
    let base = format!("{}?per_page=100", events_path(REPO));
    let sides = check(
        Case::new("ev_outage", Pass::Events)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(move |gh| {
                let events: Vec<Value> = prs
                    .iter()
                    .map(|pr| {
                        issue_event(
                            5100 + pr.number,
                            Some("closed"),
                            (11, "alice"),
                            "2020-05-01T10:00:00Z",
                            Some(pr),
                        )
                    })
                    .collect();
                gh.get(
                    &format!("{}?per_page=100", events_path(REPO)),
                    vec![Scripted::ok(&json!(events)).paged(&base, 1, 2)],
                );
                gh.get(
                    &format!("{}?page=2&per_page=100", events_path(REPO)),
                    vec![Scripted::error(503, "Service Unavailable")],
                );
                for n in 1..=11 {
                    gh.get(
                        &pr_path(REPO, n),
                        vec![Scripted::error(503, "Service Unavailable")],
                    );
                }
            }),
    );
    both(&sides, |s| {
        let lines = s.lines(0);
        let count =
            |part: &[String], prefix: &str| part.iter().filter(|l| l.starts_with(prefix)).count();
        let pr_try = "Server Error (PullRequests.Get) for {Repo: org/repo, Number: ";
        let pr_lost = "Error: getting the PR failed 2 times, its events are kept: ";
        let limit = lines
            .iter()
            .position(|l| {
                l == "ghapi2db: 10 GitHub API calls failed after all retries, from now on a failing call is not tried again"
            })
            .unwrap_or_else(|| panic!("no limit line in {lines:#?}"));
        // ten pull requests with both tries
        assert_eq!(
            (
                count(&lines[..limit], pr_try),
                count(&lines[..limit], pr_lost)
            ),
            (20, 10),
            "{lines:#?}"
        );
        // then one try for the eleventh pull request and one for the second page of the events
        assert_eq!(
            (
                count(&lines[limit..], pr_try),
                count(&lines[limit..], pr_lost)
            ),
            (1, 1),
            "{lines:#?}"
        );
        assert_eq!(
            s.count_prefix(0, "Server Error (Issues.ListRepositoryEvents) for "),
            1
        );
        assert_eq!(
            s.count_prefix(
                0,
                "Error: GetRateLimit call failed 2 times while getting events, aborting"
            ),
            1
        );
        // page 1, 10 pull requests twice, 1 pull request once, page 2 once
        s.expect_line(0, "GH Repo Events/PRs API calls: 23");
        // what was read before is stored
        assert_eq!(s.count("select count(*) from gha_issues"), 11);
        assert_eq!(s.count("select count(*) from gha_pull_requests"), 0);
        s.expect_line(
            0,
            &lost_calls(
                12,
                "org/repo issue events; org/repo pull request 1; org/repo pull request 10; \
                 org/repo pull request 11; org/repo pull request 2; org/repo pull request 3; \
                 org/repo pull request 4; org/repo pull request 5; org/repo pull request 6; \
                 org/repo pull request 7 and 2 more",
            ),
        );
        assert_eq!(s.code(0), Some(3));
    });
}

// ---------------------------------------------------------------------------
// SHA-256 git repositories: 64 character commit ids
// ---------------------------------------------------------------------------

/// The position of the eleven "Widened commit id column(s)" lines of a run:
/// they come in one block, in table order.
fn widened_block(lines: &[String]) -> usize {
    let first = lines
        .iter()
        .position(|l| l == WIDENED_COMMIT_IDS[0])
        .unwrap_or_else(|| panic!("no widening line in {lines:#?}"));
    assert_eq!(
        lines[first..first + WIDENED_COMMIT_IDS.len()],
        WIDENED_COMMIT_IDS.map(String::from),
        "{lines:#?}"
    );
    first
}

#[test]
fn sha256_commit_ids_widen_a_database_created_before() {
    // The GitHub API returns 64 character ids for a repository with SHA-256 object ids
    // (production: kubevela/aws-auth-provider, 2026-12). ghapi2db run on its own (a backfill)
    // on a database with the old varchar(40) columns widens them first, then stores the pull
    // request with its ids in full.
    let pr = IssueSpec::new(7002, 2).pr();
    let pr_b = pr.clone();
    let (base, head, merge) = ("a".repeat(64), "b".repeat(64), "1".repeat(64));
    let (base_b, head_b, merge_b) = (base.clone(), head.clone(), merge.clone());
    let sides = check(
        Case::new("sha256_ev", Pass::Events)
            .seed(NARROW_COMMIT_IDS)
            .setup(move |gh| {
                gh.get_ok(
                    &events_path(REPO),
                    &json!([issue_event(
                        5002,
                        Some("closed"),
                        (11, "alice"),
                        "2020-05-01T10:00:00Z",
                        Some(&pr)
                    )]),
                );
                let mut v = pr_json(&pr_b);
                v["base"]["sha"] = json!(base_b.as_str());
                v["head"]["sha"] = json!(head_b.as_str());
                v["merge_commit_sha"] = json!(merge_b.as_str());
                gh.get_ok(&pr_path(REPO, 2), &v);
            })
            .runs(2),
    );
    both(&sides, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.code(1), Some(0));
        let lines = s.lines(0);
        let first = widened_block(&lines);
        // before anything is asked from GitHub or written
        let events_part = lines.iter().position(|l| l == EVENTS_PART).unwrap();
        assert!(first < events_part, "{lines:#?}");
        s.expect_no_prefix(0, "Warning: cannot");
        // the second run has nothing to widen
        s.expect_no_prefix(1, "Widened commit id column(s)");
        s.expect_no_prefix(1, "Warning: cannot");
        let con = s.db.conn();
        assert_eq!(cpg::not_wide_commit_ids(&con), Vec::<String>::new());
        con.close();
        assert_eq!(
            s.query("select number, base_sha, head_sha, merge_commit_sha from gha_pull_requests"),
            vec![vec![
                "2".to_string(),
                base.clone(),
                head.clone(),
                merge.clone()
            ]]
        );
    });
}

#[test]
fn sha256_commit_ids_in_restored_comments_and_reviews() {
    // The restore passes store the commit id of review comments, commit comments and reviews:
    // 64 characters for a SHA-256 repository, on a database with the old columns.
    let sha = "c".repeat(64);
    let sha_b = sha.clone();
    let sides = check(
        Case::new("sha256_rc", Pass::Comments)
            .seed(NARROW_COMMIT_IDS)
            .seed(&issue_and_pr_seed())
            .setup(move |gh| {
                gh.get_ok(&issue_comments_path(REPO), &json!([]));
                let mut review_comment = review_comment_json(
                    91001,
                    2,
                    (12, "bob"),
                    "2020-05-02T10:00:00Z",
                    "Nit",
                    Some(95001),
                );
                review_comment["commit_id"] = json!(sha_b.as_str());
                review_comment["original_commit_id"] = json!(sha_b.as_str());
                gh.get_ok(&review_comments_path(REPO), &json!([review_comment]));
                let mut commit_comment =
                    commit_comment_json(92002, (11, "alice"), "2020-05-03T10:00:00Z", "LGTM");
                commit_comment["commit_id"] = json!(sha_b.as_str());
                gh.get_ok(&commit_comments_path(REPO), &json!([commit_comment]));
            }),
    );
    both(&sides, |s| {
        assert_eq!(s.code(0), Some(0));
        widened_block(&s.lines(0));
        s.expect_line(
            0,
            "ghapi2db comments restore: processed 1 repos, 3 pages, checked 2, restored 2",
        );
        assert_eq!(
            s.query("select id, coalesce(commit_id, '-'), coalesce(original_commit_id, '-'), dup_type from gha_comments order by id"),
            vec![
                vec![
                    "91001".to_string(),
                    sha.clone(),
                    sha.clone(),
                    "PullRequestReviewCommentEvent".to_string()
                ],
                vec![
                    "92002".to_string(),
                    sha.clone(),
                    "-".to_string(),
                    "CommitCommentEvent".to_string()
                ],
            ]
        );
    });
    // reviews
    let sha = "d".repeat(64);
    let sha_b = sha.clone();
    let sides = check(
        Case::new("sha256_rr", Pass::Reviews)
            .seed(NARROW_COMMIT_IDS)
            .seed(&issue_and_pr_seed())
            .setup(move |gh| {
                let mut pr = pr_list_json(2, "2020-05-05T12:00:00Z");
                pr["head"]["sha"] = json!(sha_b.as_str());
                pr["base"]["sha"] = json!(sha_b.as_str());
                gh.get_ok("/repos/org/repo/pulls", &json!([pr]));
                let mut review = review_json(
                    95001,
                    (11, "alice"),
                    "2020-05-05T10:00:00Z",
                    "APPROVED",
                    Some("Ship it"),
                );
                review["commit_id"] = json!(sha_b.as_str());
                gh.get_ok("/repos/org/repo/pulls/2/reviews", &json!([review]));
            }),
    );
    both(&sides, |s| {
        assert_eq!(s.code(0), Some(0));
        widened_block(&s.lines(0));
        assert_eq!(
            s.query("select id, commit_id from gha_reviews order by id"),
            vec![vec!["95001".to_string(), sha.clone()]]
        );
        let con = s.db.conn();
        let stored = cpg::stored_commit_ids(&con);
        con.close();
        assert!(
            stored
                .iter()
                .any(|l| l.starts_with("gha_reviews.commit_id: 1 64 64")),
            "{stored:#?}"
        );
    });
}

// ---------------------------------------------------------------------------
// Repository events feed: smaller pages when GitHub cannot build a page
// ---------------------------------------------------------------------------

/// The `Link`-header base of the feed pages of `per_page` events.
fn feed_sized_base(repo: &str, per_page: i64) -> String {
    format!("{}?per_page={per_page}", feed_path(repo))
}

/// The route of page `page` of the feed read `per_page` events at a time.
fn feed_sized_page(repo: &str, per_page: i64, page: i64) -> String {
    format!("{}&page={page}", feed_sized_base(repo, per_page))
}

/// How many requests asked for this page of the feed of org/repo.
fn feed_requests(s: &Side, per_page: i64, page: i64) -> usize {
    let wanted = format!("GET /repos/org/repo/events?page={page}&per_page={per_page} ");
    s.requests()
        .iter()
        .filter(|r| r.starts_with(&wanted))
        .count()
}

/// How many requests asked for any page of `per_page` events of the feed of org/repo.
fn feed_size_requests(s: &Side, per_page: i64) -> usize {
    let wanted = format!("&per_page={per_page} ");
    s.requests()
        .iter()
        .filter(|r| r.starts_with("GET /repos/org/repo/events?page=") && r.contains(&wanted))
        .count()
}

const FEED_ASKING: &str = "ghapi2db repo events: org/repo events page ";

#[test]
fn repo_events_smaller_pages_when_github_cannot_build_a_page() {
    // Production, 2026-12-11: GitHub answers 502 after 10 seconds for a page of 100 events of a
    // feed full of release events with many assets, on every try. The answer is not tried
    // again: the same events are read 10 per page, nothing is lost and the run is clean.
    let sides = check(
        Case::new("fe_small10", Pass::RepoEvents)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &feed_sized_base(REPO, 100),
                    vec![Scripted::error(502, "Server Error")],
                );
                // GitHub filters a page after it cut it: 10, 8 and 5 events, `Link: next` decides
                for (page, n) in [(1, 10), (2, 8), (3, 5)] {
                    gh.get(
                        &feed_sized_page(REPO, 10, page),
                        vec![Scripted::ok(&feed_watch_events(
                            (REPO_ID, REPO),
                            9300001 + (page - 1) * 10,
                            n,
                            &format!("2020-05-0{}T10:00:00Z", 4 - page),
                            None,
                        ))
                        .paged(&feed_sized_base(REPO, 10), page, 3)],
                    );
                }
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1: status 502, asking for 10 events per page",
        );
        assert_eq!(count_lines(s, FEED_ASKING, " events per page"), 1);
        // no retry, no wait, nothing given up
        assert_eq!(count_lines(s, FEED_ASKING, "/2"), 0);
        s.expect_no_prefix(0, "ghapi2db: ");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 3 pages, checked 23, restored 23",
        );
        assert_eq!(s.code(0), Some(0));
        assert_eq!(feed_size_requests(s, 100), 1);
        assert_eq!(feed_requests(s, 100, 1), 1);
        for page in 1..=3 {
            assert_eq!(feed_requests(s, 10, page), 1, "page {page}");
        }
        assert_eq!(feed_size_requests(s, 10), 3);
        assert_eq!(feed_size_requests(s, 1), 0);
        assert_eq!(
            s.count("select count(*) from gha_events where type = 'WatchEvent' and id > 9300000"),
            23
        );
    });
}

#[test]
fn repo_events_one_event_per_page_when_ten_are_too_many() {
    // Two of the production feeds cannot be served 10 events per page either (502 or 504): they
    // are read one event per page. A page can be empty (GitHub filtered its event) while more
    // pages follow.
    let sides = check(
        Case::new("fe_small1", Pass::RepoEvents)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &feed_sized_base(REPO, 100),
                    vec![Scripted::error(502, "Server Error")],
                );
                gh.get(
                    &feed_sized_base(REPO, 10),
                    vec![Scripted::error(504, "Gateway Timeout")],
                );
                for page in 1..=4 {
                    let events = if page == 2 {
                        json!([])
                    } else {
                        feed_watch_events(
                            (REPO_ID, REPO),
                            9310000 + page,
                            1,
                            &format!("2020-05-0{}T10:00:00Z", 5 - page),
                            None,
                        )
                    };
                    gh.get(
                        &feed_sized_page(REPO, 1, page),
                        vec![Scripted::ok(&events).paged(&feed_sized_base(REPO, 1), page, 4)],
                    );
                }
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1: status 502, asking for 10 events per page",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1 (10 per page): status 504, asking for 1 events per page",
        );
        assert_eq!(count_lines(s, FEED_ASKING, " events per page"), 2);
        assert_eq!(count_lines(s, FEED_ASKING, "/2"), 0);
        s.expect_no_prefix(0, "ghapi2db: ");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 4 pages, checked 3, restored 3",
        );
        assert_eq!(s.code(0), Some(0));
        assert_eq!(feed_size_requests(s, 100), 1);
        assert_eq!(feed_size_requests(s, 10), 1);
        for page in 1..=4 {
            assert_eq!(feed_requests(s, 1, page), 1, "page {page}");
        }
        assert_eq!(feed_size_requests(s, 1), 4);
        assert_eq!(
            s.query("select id from gha_events where id > 9310000 and id < 9320000 order by id"),
            vec![
                vec!["9310001".to_string()],
                vec!["9310003".to_string()],
                vec!["9310004".to_string()]
            ]
        );
    });
}

#[test]
fn repo_events_smaller_pages_start_where_the_big_page_did() {
    // The first page of 100 events is served, the second one is not: the events from the 101st
    // on are read 10 per page (page 11), down to the 300th event (page 30). GitHub announces a
    // page 31; it is not asked for (422, as page 4 of 100 events).
    let sides = check(
        Case::new("fe_smallmid", Pass::RepoEvents)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &feed_sized_page(REPO, 100, 1),
                    vec![Scripted::ok(&feed_watch_events(
                        (REPO_ID, REPO),
                        9320001,
                        96,
                        "2020-05-03T10:00:00Z",
                        None,
                    ))
                    .paged(&feed_sized_base(REPO, 100), 1, 3)],
                );
                gh.get(
                    &feed_sized_page(REPO, 100, 2),
                    vec![Scripted::error(502, "Server Error")],
                );
                for page in 11..=31 {
                    gh.get(
                        &feed_sized_page(REPO, 10, page),
                        vec![Scripted::ok(&feed_watch_events(
                            (REPO_ID, REPO),
                            9320001 + (page - 1) * 10,
                            10,
                            "2020-05-02T10:00:00Z",
                            None,
                        ))
                        .paged(&feed_sized_base(REPO, 10), page, 31)],
                    );
                }
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 2: status 502, asking for 10 events per page",
        );
        assert_eq!(count_lines(s, FEED_ASKING, " events per page"), 1);
        assert_eq!(count_lines(s, FEED_ASKING, "/2"), 0);
        s.expect_no_prefix(0, "ghapi2db: ");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 21 pages, checked 296, restored 296",
        );
        assert_eq!(s.code(0), Some(0));
        assert_eq!(feed_requests(s, 100, 1), 1);
        assert_eq!(feed_requests(s, 100, 2), 1);
        assert_eq!(feed_size_requests(s, 100), 2);
        for page in 11..=30 {
            assert_eq!(feed_requests(s, 10, page), 1, "page {page}");
        }
        assert_eq!(feed_size_requests(s, 10), 20);
        assert_eq!(feed_size_requests(s, 1), 0);
        assert_eq!(
            s.count("select count(*) from gha_events where id > 9320000 and id < 9330000"),
            296
        );
    });
}

#[test]
fn repo_events_given_up_when_one_event_per_page_fails_too() {
    // GitHub answers 502 whatever the page size: one event per page is tried again like any
    // other call, then given up and reported, as before (the worst case is what it was).
    let sides = check(
        Case::new("fe_smallfail", Pass::RepoEvents)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(&feed_path(REPO), vec![Scripted::error(502, "Server Error")]);
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1: status 502, asking for 10 events per page",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1 (10 per page): status 502, asking for 1 events per page",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1 (1 per page): status 502, retry 1/2",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1 (1 per page): status 502, retry 2/2",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1 (1 per page): giving up after 2 retries",
        );
        s.expect_line(
            0,
            &lost_calls(
                1,
                "ghapi2db repo events: org/repo events page 1 (1 per page)",
            ),
        );
        assert_eq!(s.code(0), Some(3));
        assert_eq!(feed_size_requests(s, 100), 1);
        assert_eq!(feed_size_requests(s, 10), 1);
        assert_eq!(feed_size_requests(s, 1), 2);
    });
}

#[test]
fn repo_events_other_server_errors_keep_the_page_size() {
    // Only 502 and 504 mean that the page is too big. A 503 is tried again with the same page
    // size and recovers...
    let sides = check(
        Case::new("fe_503", Pass::RepoEvents)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &feed_sized_page(REPO, 100, 1),
                    vec![
                        Scripted::error(503, "Service Unavailable"),
                        Scripted::ok(&feed_watch_events(
                            (REPO_ID, REPO),
                            9340001,
                            5,
                            "2020-05-03T10:00:00Z",
                            None,
                        )),
                    ],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1: status 503, retry 1/2",
        );
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1: recovered after 1 retries",
        );
        assert_eq!(count_lines(s, FEED_ASKING, " events per page"), 0);
        s.expect_no_prefix(0, "ghapi2db: ");
        s.expect_line(
            0,
            "ghapi2db repo events: processed 1 repos, 1 pages, checked 5, restored 5",
        );
        assert_eq!(s.code(0), Some(0));
        assert_eq!(feed_size_requests(s, 100), 2);
        assert_eq!(feed_size_requests(s, 10), 0);
    });
    // ... and a 500 on every try is given up with the page size it had
    let sides = check(
        Case::new("fe_500", Pass::RepoEvents)
            .env("GHA2DB_MAX_GHAPI_WAIT", "0")
            .setup(|gh| {
                gh.get(
                    &feed_path(REPO),
                    vec![Scripted::error(500, "Internal Server Error")],
                );
            }),
    );
    both(&sides, |s| {
        s.expect_line(
            0,
            "ghapi2db repo events: org/repo events page 1: giving up after 2 retries",
        );
        assert_eq!(count_lines(s, FEED_ASKING, " events per page"), 0);
        s.expect_line(
            0,
            &lost_calls(1, "ghapi2db repo events: org/repo events page 1"),
        );
        assert_eq!(s.code(0), Some(3));
        assert_eq!(feed_size_requests(s, 100), 2);
        assert_eq!(feed_size_requests(s, 10), 0);
        assert_eq!(feed_size_requests(s, 1), 0);
    });
}
