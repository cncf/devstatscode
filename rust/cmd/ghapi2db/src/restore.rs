//! Port of `cmd/ghapi2db/restore.go`: the restore passes for comments,
//! reviews, forks, releases and stars missed by GH Archive.

use std::collections::BTreeMap;
use std::sync::{mpsc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use devstatscode::consts::HIDE_CFG_FILE;
use devstatscode::ghapi::{current_repo_id, fmt_slice, get_rate_limits, repo_name_at, GoDuration};
use devstatscode::github::{
    self, Client, Error, GoTime, IssueListCommentsOptions, ListOptions,
    PullRequestListCommentsOptions, PullRequestListOptions, RepositoryListForksOptions, Response,
    Stargazer, Timestamp, User,
};
use devstatscode::gofmt;
use devstatscode::io::read_file;
use devstatscode::pg::api::{n_value, query_sql_with_err};
use devstatscode::pg::{PgConn, SqlArg};
use devstatscode::restore::{
    restore_commit_comment, restore_fork, restore_issue_comment, restore_release, restore_review,
    restore_review_comment, restore_star,
};
use devstatscode::string::{get_hidden, maybe_hide_func};
use devstatscode::threads::get_threads_num;
use devstatscode::time::progress_info;
use devstatscode::{fatal_on_err, fatalf, printf, Ctx};
use serde::Deserialize;

use crate::heartbeat::{scope_suffix, ApiPass};
use crate::{db_time, get_api_params, MaybeHide};

pub const RESTORE_PAGE_CAP: i64 = 2000;

/// Go `restoreStats`.
#[derive(Clone, Debug, Default)]
pub struct RestoreStats {
    pub checked: usize,
    pub restored: usize,
    pub pages: usize,
    /// repos whose stargazer list GitHub refuses to return (restricted to repository admins
    /// since 2026-06-30) although the repository has stars - stars restore only
    pub unavailable: usize,
    pub min_dt: Option<DateTime<Utc>>,
    pub max_dt: Option<DateTime<Utc>>,
    /// event ids of restored rows that produce postprocessed data (comments/reviews - text
    /// sources); forks/releases/stars restores add no gha_texts/labels/issue-PR-link rows,
    /// so they are counted but never collected here (they must not trigger a postprocess)
    pub eids: Vec<i64>,
    /// restored events per GHA event type - repo events feed and issues/PRs sweep
    pub types: BTreeMap<String, usize>,
    /// issues/PRs sweep: upgraded stub gha_pull_requests rows, the pull requests they belong to,
    /// gha_issues rows attached to pull requests that had none
    pub stub_rows: usize,
    pub stub_prs: usize,
    pub issue_rows: usize,
    /// repo events feed: repositories and events outside the project's org/repo/actor rules (bug 75)
    pub filtered_repos: usize,
    pub filtered_events: usize,
}

impl RestoreStats {
    /// Count one restored event of the given type.
    pub fn add_type(&mut self, e_type: &str) {
        *self.types.entry(e_type.to_string()).or_insert(0) += 1;
    }

    /// `"TypeA N, TypeB M"` sorted by type name.
    fn types_summary(&self) -> String {
        self.types
            .iter()
            .map(|(name, n)| format!("{name} {n}"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn mark(&mut self, dt: DateTime<Utc>) {
        if self.min_dt.map(|m| dt < m).unwrap_or(true) {
            self.min_dt = Some(dt);
        }
        if self.max_dt.map(|m| dt > m).unwrap_or(true) {
            self.max_dt = Some(dt);
        }
    }

    pub fn merge(&mut self, o: RestoreStats) {
        self.checked += o.checked;
        self.restored += o.restored;
        self.pages += o.pages;
        self.unavailable += o.unavailable;
        self.stub_rows += o.stub_rows;
        self.stub_prs += o.stub_prs;
        self.issue_rows += o.issue_rows;
        self.filtered_repos += o.filtered_repos;
        self.filtered_events += o.filtered_events;
        if let Some(m) = o.min_dt {
            self.mark(m);
        }
        if let Some(m) = o.max_dt {
            self.mark(m);
        }
        self.eids.extend(o.eids);
        for (e_type, n) in o.types {
            *self.types.entry(e_type).or_insert(0) += n;
        }
    }
}

/// Go `ghClients`: the GitHub clients (one per token) of a restore pass.
/// [`GhClients::call`] picks the client for every single request (bug 65:
/// one client per repository exhausted its token on a repository needing
/// thousands of requests - the P1-C stub sweep - and skipped the rest of it
/// while the other tokens were idle) by the rate limits observed in the
/// responses (`X-RateLimit-Remaining`/`Reset`): `GET /rate_limit` no longer
/// reflects the real usage (2026-09: it reported 5000 remaining for tokens
/// whose responses said 0), so a token is only trusted after its first
/// answer; one answering "rate limit exceeded" is not used again before its
/// reset and the request is repeated with the next token - the rate limit
/// error reaches the caller only when every token is exhausted.
pub struct GhClients<'a> {
    ctx: &'a Ctx,
    gcs: &'a [Client],
    seen: Mutex<Vec<TokenState>>,
}

/// The rate limit of one token as seen in its last response.
#[derive(Clone, Copy, Default)]
struct TokenState {
    known: bool,
    remaining: i64,
    reset: Option<DateTime<Utc>>,
}

impl TokenState {
    /// The remaining points: a token not seen yet (or past its reset)
    /// counts as full.
    fn remaining_now(&self, now: DateTime<Utc>) -> i64 {
        match self.reset {
            Some(reset) if self.known && reset > now => self.remaining,
            _ => UNKNOWN_REMAINING,
        }
    }
}

const UNKNOWN_REMAINING: i64 = 1 << 30;

/// Go `responseStatus`: the HTTP status of a [`GhClients::call`] outcome —
/// the response's, 403 when every token was exhausted (no response then,
/// only the rate limit error), 0 when there is no response for another reason.
pub(crate) fn response_status<T>(r: &github::ApiResult<T>) -> u16 {
    match (&r.response, &r.error) {
        (Some(resp), _) => resp.status,
        (None, Some(Error::RateLimit { .. })) => 403,
        _ => 0,
    }
}

impl<'a> GhClients<'a> {
    pub fn new(ctx: &'a Ctx, gcs: &'a [Client]) -> Self {
        GhClients {
            ctx,
            gcs,
            seen: Mutex::new(vec![TokenState::default(); gcs.len()]),
        }
    }

    /// The index of the client with the most remaining points (never seen =
    /// full), `None` when every token is exhausted (then the soonest reset);
    /// the picked token's remaining is decremented so concurrent requests
    /// spread.
    fn pick(&self) -> Result<usize, Option<DateTime<Utc>>> {
        let now = Utc::now();
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        let mut best: Option<(usize, i64)> = None;
        let mut soonest: Option<DateTime<Utc>> = None;
        for (i, st) in seen.iter().enumerate() {
            let rem = st.remaining_now(now);
            if rem <= 0 {
                if soonest.is_none_or(|s| st.reset.is_some_and(|r| r < s)) {
                    soonest = st.reset;
                }
                continue;
            }
            if best.is_none_or(|(_, b)| rem > b) {
                best = Some((i, rem));
            }
        }
        match best {
            Some((i, rem)) => {
                if rem != UNKNOWN_REMAINING {
                    seen[i].remaining -= 1;
                }
                Ok(i)
            }
            None => Err(soonest),
        }
    }

    /// Records the rate limit seen in a response of the client `i`
    /// (exhausted: remaining 0 until the reset).
    fn observe(&self, i: usize, rate: &github::Rate, exhausted: bool) {
        let now = Utc::now();
        let mut reset = rate.reset.map(|t| t.0);
        if exhausted && !reset.is_some_and(|r| r > now) {
            // no usable reset in the answer: leave the token alone for a minute
            reset = Some(now + Duration::from_secs(60));
        }
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        seen[i] = TokenState {
            known: true,
            remaining: if exhausted { 0 } else { rate.remaining },
            reset,
        };
    }

    /// The number of tokens not known to be exhausted.
    fn available(&self) -> usize {
        let now = Utc::now();
        let seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        seen.iter().filter(|st| st.remaining_now(now) > 0).count()
    }

    /// Runs `call` with the picked client, moving to the next token on
    /// "rate limit exceeded".
    pub fn call<T>(&self, call: impl Fn(&Client) -> github::ApiResult<T>) -> github::ApiResult<T> {
        loop {
            let idx = match self.pick() {
                Ok(idx) => idx,
                Err(soonest) => {
                    let reset = soonest.map(Timestamp);
                    let n = self.gcs.len();
                    return github::ApiResult {
                        value: None,
                        response: None,
                        error: Some(Error::RateLimit {
                            method: String::new(),
                            url: String::new(),
                            status: 403,
                            message: format!(
                                "all {n} tokens exhausted until {}",
                                gofmt::time(
                                    reset
                                        .map(|t| t.0)
                                        .unwrap_or_default()
                                        .with_timezone(&chrono::Local)
                                )
                            ),
                            rate: github::Rate {
                                limit: 0,
                                remaining: 0,
                                reset,
                            },
                        }),
                    };
                }
            };
            let r = call(&self.gcs[idx]);
            if let Some(Error::RateLimit { rate, .. }) = &r.error {
                self.observe(idx, rate, true);
                if self.ctx.github_debug > 0 {
                    printf!(
                        "token {} exhausted until {} ({} tokens left)\n",
                        idx,
                        gofmt::time(rate.reset_time().with_timezone(&chrono::Local)),
                        self.available()
                    );
                }
                continue;
            }
            if let Some(resp) = &r.response {
                if resp.rate.limit > 0 {
                    self.observe(idx, &resp.rate, false);
                }
            }
            return r;
        }
    }
}

/// The per-repository arguments of a restore function (Go `restoreRepoFunc`).
pub struct RepoJob<'a> {
    pub gc: &'a GhClients<'a>,
    pub c: &'a PgConn,
    pub ctx: &'a Ctx,
    pub org: &'a str,
    pub repo: &'a str,
    pub org_repo: &'a str,
    pub repo_id: i64,
    pub org_id: SqlArg,
    pub recent_dt: DateTime<Utc>,
    pub maybe_hide: MaybeHide<'a>,
}

/// A restore function (shared by the worker threads; the feed pass captures its project filter).
pub type RestoreRepoFunc<'f> = &'f (dyn Fn(&RepoJob<'_>, &mut RestoreStats) + Sync);

/// Go `numberFromURL`: the trailing number of an API URL (0 when absent).
fn number_from_url(url: Option<&str>) -> i64 {
    let url = match url {
        None => return 0,
        Some(u) => u,
    };
    url.rsplit('/').next().and_then(go_atoi).unwrap_or(0)
}

/// Go `strconv.Atoi` (an optional sign, decimal digits only).
fn go_atoi(s: &str) -> Option<i64> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

fn one_row_present(c: &PgConn, ctx: &Ctx, query: &str, args: &[SqlArg]) -> bool {
    let mut rows = query_sql_with_err(c, ctx, query, args);
    let mut present = false;
    while rows.next() {
        present = true;
    }
    fatal_on_err(rows.err());
    fatal_on_err(rows.close());
    present
}

fn id_present(c: &PgConn, ctx: &Ctx, table: &str, e_type: &str, id: i64) -> bool {
    one_row_present(
        c,
        ctx,
        &format!(
            "select 1 from {} where id = {} and dup_type = {} limit 1",
            table,
            n_value(1),
            n_value(2)
        ),
        &[SqlArg::Int(id), SqlArg::from(e_type)],
    )
}

fn fork_present(c: &PgConn, ctx: &Ctx, forkee_id: i64) -> bool {
    one_row_present(
        c,
        ctx,
        &format!(
            "select 1 from gha_forkees f, gha_payloads p where f.id = {} and p.event_id = f.event_id and p.forkee_id = f.id and p.dup_type = 'ForkEvent' limit 1",
            n_value(1)
        ),
        &[SqlArg::Int(forkee_id)],
    )
}

/// Go `starPresent`: is the star stored: under the repository's name or, for
/// a renamed repository, under any of its names (the repository id) - stars
/// are the only restored objects without an id of their own, so the name must
/// not decide whether one is restored again.
fn star_present(
    c: &PgConn,
    ctx: &Ctx,
    actor_id: i64,
    org_repo: &str,
    repo_id: i64,
    starred_at: GoTime,
) -> bool {
    one_row_present(
        c,
        ctx,
        &format!(
            "select 1 from gha_events where type = 'WatchEvent' and actor_id = {} and (dup_repo_name = {} or repo_id = {}) and created_at = {} limit 1",
            n_value(1),
            n_value(2),
            n_value(3),
            n_value(4)
        ),
        &[
            SqlArg::Int(actor_id),
            SqlArg::from(org_repo),
            SqlArg::Int(repo_id),
            SqlArg::Time(starred_at.0),
        ],
    )
}

/// Go `repoIDs`: the repository id (0 when unknown) and organization id
/// (NULL when none): the current id of the name (`current_repo_id`, bug 68:
/// not `max(repo_id)`, which returned a placeholder id for
/// kubernetes/kubernetes), from `gha_repos` when the repository has no events
/// yet (a GHA gap).
pub fn repo_ids(c: &PgConn, ctx: &Ctx, org_repo: &str) -> (i64, SqlArg) {
    let Some(ids) = current_repo_id(c, ctx, org_repo) else {
        return (0, SqlArg::Null);
    };
    if !ids.native && ctx.debug > 0 {
        printf(&format!(
            "{org_repo}: no events, using gha_repos id {}\n",
            ids.repo_id
        ));
    }
    let org_id = match ids.org_id {
        None => SqlArg::Null,
        Some(o) => SqlArg::Int(o),
    };
    (ids.repo_id, org_id)
}

/// The result of one API page call: Go's `(*github.Response, more, error)`.
pub type PageResult = (Option<Response>, bool, Option<Error>);

/// Go `time.Until(t)` as a Go duration.
fn time_until(t: DateTime<Utc>) -> GoDuration {
    GoDuration((t - Utc::now()).num_nanoseconds().unwrap_or(i64::MAX))
}

/// Go `apiFailuresExitCode`: the exit status of a run that finished all its passes but lost at
/// least one GitHub API call after all retries (0: nothing was lost; 1 and 2: fatal errors).
pub const API_FAILURES_EXIT_CODE: i32 = 3;

/// Go `apiFailuresShown`: how many lost calls the final line names.
const API_FAILURES_SHOWN: usize = 10;

/// Go `apiFailuresPatience`: after this many calls were given up in one run GitHub is not
/// answering (or the run is incomplete anyway): a failing call is not tried again from then on,
/// so a run during a GitHub outage does not wait through all the pauses for every call it makes.
const API_FAILURES_PATIENCE: usize = 10;

/// The GitHub API calls that still failed after all retries: what they were getting is missing
/// in this run.
static API_FAILURES: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Go `apiFailed`: remember a GitHub API call that was given up after all retries; the run goes
/// on with everything else and ends with [`API_FAILURES_EXIT_CODE`].
pub fn api_failed(info: &str) {
    let failures = {
        let mut failed = API_FAILURES.lock().unwrap_or_else(|p| p.into_inner());
        failed.push(info.to_string());
        failed.len()
    };
    if failures == API_FAILURES_PATIENCE {
        printf!(
            "ghapi2db: {} GitHub API calls failed after all retries, from now on a failing call is not tried again\n",
            failures
        );
    }
}

/// Go `apiRetryAllowed`: false when so many calls were given up in this run
/// ([`API_FAILURES_PATIENCE`]) that a failing call is not tried again.
pub fn api_retry_allowed() -> bool {
    API_FAILURES.lock().unwrap_or_else(|p| p.into_inner()).len() < API_FAILURES_PATIENCE
}

/// Go `apiFailuresLine`: the final line about the calls given up and their number (`None` when
/// there were none); the calls are named in alphabetical order (the passes run in threads), the
/// first [`API_FAILURES_SHOWN`] of them.
pub fn api_failures_line() -> Option<(String, usize)> {
    let mut shown = API_FAILURES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let failures = shown.len();
    if failures == 0 {
        return None;
    }
    shown.sort();
    let more = if failures > API_FAILURES_SHOWN {
        shown.truncate(API_FAILURES_SHOWN);
        format!(" and {} more", failures - API_FAILURES_SHOWN)
    } else {
        String::new()
    };
    Some((
        format!(
            "ghapi2db: {} GitHub API call(s) failed after all retries, the data may be incomplete: {}{}",
            failures,
            shown.join("; "),
            more
        ),
        failures,
    ))
}

/// Go `apiRetryPause`: the pause before the next try of a GitHub API call that failed with a
/// server or transport error — 2, 4, 8, … seconds, never more than `GHA2DB_MAX_GHAPI_WAIT`
/// (`ctx.max_ghapi_wait_seconds`); no pause after the last try (`try_` counts from 1).
pub fn api_retry_pause(ctx: &Ctx, try_: i64) -> Duration {
    if try_ >= ctx.max_ghapi_retry || try_ < 1 {
        return Duration::ZERO;
    }
    let mut secs = ctx.max_ghapi_wait_seconds;
    if try_ < 30 && (1i64 << try_) < secs {
        secs = 1i64 << try_;
    }
    if secs < 0 {
        secs = 0;
    }
    Duration::from_secs(secs as u64)
}

/// Go `apiRetryWait`: sleep [`api_retry_pause`].
pub fn api_retry_wait(ctx: &Ctx, try_: i64) {
    let wait = api_retry_pause(ctx, try_);
    if !wait.is_zero() {
        std::thread::sleep(wait);
    }
}

/// Go `apiPage` - true: process next page, false: skip repo; retries 403
/// abuse with backoff; an HTTP 5xx answer, a 401 (GitHub answers "Bad
/// credentials" for a good token now and then; another token is used on the
/// next try) and a call without any answer are tried again too
/// ([`api_retry_wait`], [`api_retry_allowed`]), and what such errors make it
/// give up is remembered ([`api_failed`]).
pub fn api_page(ctx: &Ctx, info: &str, call: &mut dyn FnMut() -> PageResult) -> bool {
    api_page_stop(ctx, info, call, None)
}

/// Go `apiPageStop`: [`api_page`] that asks `stop` (when given) about every HTTP 5xx or 401
/// answer before it is handled: when `stop` returns true the call is not tried again and not
/// remembered as failed, false is returned at once and the caller goes on in its own way (the
/// repository events feed asks for the same events in smaller pages).
pub fn api_page_stop(
    ctx: &Ctx,
    info: &str,
    call: &mut dyn FnMut() -> PageResult,
    mut stop: Option<&mut dyn FnMut(&Response) -> bool>,
) -> bool {
    let mut failed = 0;
    for try_ in 1..=ctx.max_ghapi_retry {
        let (resp, more, err) = call();
        let status = resp.as_ref().map(|r| r.status).unwrap_or(0);
        if resp.is_some() && (status == 404 || status == 410) {
            return false;
        }
        if let Some(e) = &err {
            match e {
                Error::RateLimit { rate, .. } => {
                    let wait = time_until(rate.reset_time());
                    if wait.seconds() <= ctx.max_ghapi_wait_seconds as f64 {
                        if wait.0 > 0 {
                            GoDuration(wait.0 + 1_000_000_000).sleep();
                        }
                        continue;
                    }
                    if ctx.ghapi_error_is_fatal {
                        fatalf!("{}: rate limited, don't want to wait {}", info, wait);
                    }
                    printf!("{}: rate limited, reset in {}, skipping\n", info, wait);
                    return false;
                }
                Error::Abuse { retry_after, .. } => {
                    let mut wait = GoDuration::from_secs(10 * try_);
                    if let Some(ra) = retry_after {
                        wait = GoDuration(ra.as_nanos() as i64);
                    }
                    if wait.seconds() <= ctx.max_ghapi_wait_seconds as f64 {
                        printf!(
                            "{}: abuse detected, waiting {}, retry {}/{}\n",
                            info,
                            wait,
                            try_,
                            ctx.max_ghapi_retry
                        );
                        wait.sleep();
                        continue;
                    }
                    if ctx.ghapi_error_is_fatal {
                        fatalf!("{}: abuse detected, don't want to wait {}", info, wait);
                    }
                    printf!(
                        "{}: abuse detected, don't want to wait {}, skipping\n",
                        info,
                        wait
                    );
                    return false;
                }
                _ => {}
            }
        }
        if resp.is_some() && status == 403 {
            printf!(
                "{}: abuse detected, retry {}/{}\n",
                info,
                try_,
                ctx.max_ghapi_retry
            );
            std::thread::sleep(Duration::from_secs(10 * try_ as u64));
            continue;
        }
        if resp.is_some() && (status >= 500 || status == 401) {
            if let (Some(stop), Some(resp)) = (stop.as_mut(), resp.as_ref()) {
                if (*stop)(resp) {
                    return false;
                }
            }
            failed += 1;
            if !api_retry_allowed() {
                printf!("{}: status {}, not tried again\n", info, status);
                api_failed(info);
                return false;
            }
            printf!(
                "{}: status {}, retry {}/{}\n",
                info,
                status,
                try_,
                ctx.max_ghapi_retry
            );
            api_retry_wait(ctx, try_);
            continue;
        }
        if resp.is_some() && status >= 400 {
            printf!("{}: status {}, skipping\n", info, status);
            return false;
        }
        if let Some(e) = err {
            if ctx.ghapi_error_is_fatal {
                fatal_on_err::<(), _>(Err(&e));
            }
            if resp.is_none() {
                failed += 1;
                if !api_retry_allowed() {
                    printf!("{}: error: {}, not tried again\n", info, e);
                    api_failed(info);
                    return false;
                }
                printf!(
                    "{}: error: {}, retry {}/{}\n",
                    info,
                    e,
                    try_,
                    ctx.max_ghapi_retry
                );
                api_retry_wait(ctx, try_);
                continue;
            }
            printf!("{}: error: {}, skipping\n", info, e);
            return false;
        }
        if failed > 0 {
            printf!("{}: recovered after {} retries\n", info, failed);
        }
        return more;
    }
    printf!(
        "{}: giving up after {} retries\n",
        info,
        ctx.max_ghapi_retry
    );
    // only what server, credentials or transport errors made us give up counts as lost (a plain
    // 403 on every try is how GitHub answers for a repository it does not serve)
    if failed > 0 {
        api_failed(info);
    }
    false
}

/// The `hint`/`rem` shared between the pass loop and its workers.
struct PassRate {
    hint: usize,
    rem: Vec<i64>,
}

/// Go `restorePass`: run `process` for every recent repository (the Go
/// goroutine pool), summing the statistics.
pub fn restore_pass(ctx: &mut Ctx, pass: ApiPass, process: RestoreRepoFunc<'_>) -> RestoreStats {
    let name = pass.label();
    let params = get_api_params(ctx, pass);
    let maybe_hide = maybe_hide_func(get_hidden(ctx, HIDE_CFG_FILE));
    let n_repos = params.repos.len();
    printf!(
        "{}: processing {} repos{}, recent date: {}\n",
        name,
        n_repos,
        scope_suffix(params.heartbeat_skipped),
        db_time(params.recent_dt)
    );
    let (hint, _, rem, _) = get_rate_limits(ctx, &params.gcs, true);
    let thr_n = get_threads_num(ctx);
    let ctx: &Ctx = ctx;
    let rate = Mutex::new(PassRate { hint, rem });
    let total = Mutex::new(RestoreStats::default());
    let mut processed = 0usize;
    let dt_start = Utc::now();
    let mut last_time = dt_start;
    let freq = Duration::from_secs(30);
    let gcs = &params.gcs;
    let c = &params.c;
    let recent_dt = params.recent_dt;
    let maybe_hide: MaybeHide<'_> = &maybe_hide;
    let clients = GhClients::new(ctx, gcs);
    let mut iter = |processed: &mut usize| {
        *processed += 1;
        if (*processed).is_multiple_of(20) {
            let (mut h, _, mut r, mut w) = get_rate_limits(ctx, gcs, true);
            if r[h] <= ctx.min_ghapi_points {
                if w[h].seconds() <= ctx.max_ghapi_wait_seconds as f64 {
                    printf!("{}: API limit reached, waiting {}\n", name, w[h]);
                    w[h].sleep();
                } else if ctx.ghapi_error_is_fatal {
                    fatalf!("{}: API limit reached, don't want to wait {}", name, w[h]);
                } else {
                    printf!("{}: API limit reached, don't want to wait {}\n", name, w[h]);
                }
                (h, _, r, w) = get_rate_limits(ctx, gcs, true);
                let _ = &w;
            }
            let mut rt = rate.lock().unwrap_or_else(|p| p.into_inner());
            rt.hint = h;
            rt.rem = r;
        }
        let msg = {
            let rt = rate.lock().unwrap_or_else(|p| p.into_inner());
            format!(
                "{}: API points: {}, hint: {}",
                name,
                fmt_slice(&rt.rem),
                rt.hint
            )
        };
        progress_info(*processed, n_repos, dt_start, &mut last_time, freq, &msg);
    };
    let process_repo = |org_repo: &str| {
        let ary: Vec<&str> = org_repo.split('/').collect();
        if ary.len() < 2 {
            printf!("WARNING: {}: malformed repo name: '{}'\n", name, org_repo);
            return;
        }
        let (repo_id, org_id) = repo_ids(c, ctx, org_repo);
        if repo_id <= 0 {
            printf!(
                "{}: {}: no existing repo_id, skipping restore\n",
                name,
                org_repo
            );
            return;
        }
        let mut stats = RestoreStats::default();
        let job = RepoJob {
            gc: &clients,
            c,
            ctx,
            org: ary[0],
            repo: ary[1],
            org_repo,
            repo_id,
            org_id,
            recent_dt,
            maybe_hide,
        };
        process(&job, &mut stats);
        total.lock().unwrap_or_else(|p| p.into_inner()).merge(stats);
    };
    let selected: Vec<&String> = params
        .repos
        .iter()
        .filter(|r| !params.is_single_repo || **r == params.single_repo)
        .collect();
    if thr_n > 1 {
        let process_repo = &process_repo;
        let (tx, rx) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let mut n_threads = 0usize;
            for repo in &selected {
                let tx = tx.clone();
                scope.spawn(move || {
                    process_repo(repo);
                    let _ = tx.send(());
                });
                n_threads += 1;
                while n_threads >= thr_n {
                    let _ = rx.recv();
                    n_threads -= 1;
                    iter(&mut processed);
                }
            }
            while n_threads > 0 {
                let _ = rx.recv();
                n_threads -= 1;
                iter(&mut processed);
            }
        });
    } else {
        for repo in &selected {
            process_repo(repo);
            iter(&mut processed);
        }
    }
    let total = total.into_inner().unwrap_or_else(|p| p.into_inner());
    printf!(
        "{}: processed {} repos, {} pages, checked {}, restored {}\n",
        name,
        processed,
        total.pages,
        total.checked,
        total.restored
    );
    if !total.types.is_empty() {
        printf!(
            "{}: restored events by type: {}\n",
            name,
            total.types_summary()
        );
    }
    if total.unavailable > 0 {
        printf!(
            "{}: stargazer lists unavailable for {}/{} repos (GitHub restricted stargazer/watcher lists to repository admins on 2026-06-30), star events cannot be restored\n",
            name,
            total.unavailable,
            processed
        );
    }
    params.c.close();
    total
}

/// Go `nameAt`: the repository name and organization id an object of the
/// given time is stored under: GitHub's API answers under the repository's
/// current name whatever the object's age, the name it had then is used
/// (`repo_name_at`: best effort, the pass's name when nothing else is known).
fn name_at(job: &RepoJob<'_>, dt: DateTime<Utc>) -> (String, SqlArg) {
    let (name, org_id, _) =
        repo_name_at(job.c, job.ctx, job.repo_id, job.org_repo, &job.org_id, dt);
    (name, org_id)
}

/// Go's `if err != nil || resp == nil || resp.StatusCode >= 400 { return resp, false, err }`.
pub fn page_failed<T>(r: &github::ApiResult<T>) -> bool {
    r.error.is_some() || r.response.is_none() || r.status() >= 400
}

fn restore_comments_repo(job: &RepoJob<'_>, stats: &mut RestoreStats) {
    let (gc, c, ctx) = (job.gc, job.c, job.ctx);
    let mut opt = IssueListCommentsOptions {
        sort: Some("updated".to_string()),
        direction: Some("asc".to_string()),
        since: Some(job.recent_dt),
        list: ListOptions {
            per_page: 100,
            page: 0,
        },
    };
    for page in 1..=RESTORE_PAGE_CAP {
        opt.list.page = page;
        let more = api_page(
            ctx,
            &format!("{} issue comments", job.org_repo),
            &mut || {
                let r = gc.call(|cl| cl.issues_list_comments(job.org, job.repo, 0, &opt));
                if page_failed(&r) {
                    return (r.response, false, r.error);
                }
                stats.pages += 1;
                for cmt in r.value.unwrap_or_default() {
                    let cid = match cmt.id {
                        Some(id) => id,
                        None => continue,
                    };
                    stats.checked += 1;
                    if id_present(c, ctx, "gha_comments", "IssueCommentEvent", cid) {
                        continue;
                    }
                    let (name, oid) = match cmt.created_at {
                        Some(t) => name_at(job, t.utc()),
                        None => (job.org_repo.to_string(), job.org_id.clone()),
                    };
                    let (eid, ok) = restore_issue_comment(
                        c,
                        ctx,
                        &name,
                        job.repo_id,
                        &oid,
                        number_from_url(cmt.issue_url.as_deref()),
                        Some(&cmt),
                        job.maybe_hide,
                    );
                    if ok {
                        stats.restored += 1;
                        stats.mark(cmt.created_at.expect("checked by the restore").utc());
                        stats.eids.push(eid);
                    }
                }
                let resp = r.response.expect("checked above");
                let more = resp.next_page != 0;
                (Some(resp), more, None)
            },
        );
        if !more {
            break;
        }
    }
    let mut popt = PullRequestListCommentsOptions {
        sort: "updated".to_string(),
        direction: "asc".to_string(),
        since: Some(job.recent_dt),
        list: ListOptions {
            per_page: 100,
            page: 0,
        },
    };
    for page in 1..=RESTORE_PAGE_CAP {
        popt.list.page = page;
        let more = api_page(
            ctx,
            &format!("{} review comments", job.org_repo),
            &mut || {
                let r = gc.call(|cl| cl.pull_requests_list_comments(job.org, job.repo, 0, &popt));
                if page_failed(&r) {
                    return (r.response, false, r.error);
                }
                stats.pages += 1;
                for cmt in r.value.unwrap_or_default() {
                    let cid = match cmt.id {
                        Some(id) => id,
                        None => continue,
                    };
                    stats.checked += 1;
                    if id_present(c, ctx, "gha_comments", "PullRequestReviewCommentEvent", cid) {
                        continue;
                    }
                    let (name, oid) = match cmt.created_at {
                        Some(t) => name_at(job, t.utc()),
                        None => (job.org_repo.to_string(), job.org_id.clone()),
                    };
                    let (eid, ok) = restore_review_comment(
                        c,
                        ctx,
                        &name,
                        job.repo_id,
                        &oid,
                        number_from_url(cmt.pull_request_url.as_deref()),
                        Some(&cmt),
                        job.maybe_hide,
                    );
                    if ok {
                        stats.restored += 1;
                        stats.mark(cmt.created_at.expect("checked by the restore").utc());
                        stats.eids.push(eid);
                    }
                }
                let resp = r.response.expect("checked above");
                let more = resp.next_page != 0;
                (Some(resp), more, None)
            },
        );
        if !more {
            break;
        }
    }
    // commit comments API has no since filter and lists ascending - walk from the last page down
    let mut copt = ListOptions {
        per_page: 100,
        page: 1,
    };
    let mut last = 1i64;
    api_page(
        ctx,
        &format!("{} commit comments last page", job.org_repo),
        &mut || {
            let r = gc.call(|cl| cl.repositories_list_comments(job.org, job.repo, copt));
            if page_failed(&r) {
                return (r.response, false, r.error);
            }
            let resp = r.response.expect("checked above");
            if resp.last_page > 1 {
                last = resp.last_page;
            }
            (Some(resp), false, None)
        },
    );
    for page in (1..=last).rev() {
        copt.page = page;
        let mut any_recent = false;
        let ok = api_page(
            ctx,
            &format!("{} commit comments", job.org_repo),
            &mut || {
                let r = gc.call(|cl| cl.repositories_list_comments(job.org, job.repo, copt));
                if page_failed(&r) {
                    return (r.response, false, r.error);
                }
                stats.pages += 1;
                for cmt in r.value.unwrap_or_default() {
                    let (cid, created_at) = match (cmt.id, cmt.created_at) {
                        (Some(id), Some(t)) if t.utc() >= job.recent_dt => (id, t),
                        _ => continue,
                    };
                    any_recent = true;
                    stats.checked += 1;
                    if id_present(c, ctx, "gha_comments", "CommitCommentEvent", cid) {
                        continue;
                    }
                    let (name, oid) = name_at(job, created_at.utc());
                    let (eid, ok) = restore_commit_comment(
                        c,
                        ctx,
                        &name,
                        job.repo_id,
                        &oid,
                        Some(&cmt),
                        job.maybe_hide,
                    );
                    if ok {
                        stats.restored += 1;
                        stats.mark(created_at.utc());
                        stats.eids.push(eid);
                    }
                }
                (r.response, true, None)
            },
        );
        if !ok || !any_recent {
            break;
        }
    }
}

/// Go `ghTokens`: the OAuth tokens of `GHA2DB_GITHUB_OAUTH` (a file path
/// when it contains `/`), separated by commas/whitespace; `-` means none.
pub(crate) fn gh_tokens(ctx: &Ctx) -> Vec<String> {
    let mut oauth = ctx.github_oauth.trim().to_string();
    if oauth.contains('/') {
        let bytes = fatal_on_err(read_file(ctx, &oauth));
        oauth = String::from_utf8_lossy(&bytes).to_string();
    }
    oauth
        .split([',', '\n', '\r', '\t', ' '])
        .filter(|p| !p.is_empty() && *p != "-")
        .map(|p| p.to_string())
        .collect()
}

struct GqlStargazer {
    starred_at: GoTime,
    login: String,
    id: i64,
}

/// Go `encoding/json` semantics for the GraphQL response structs: a JSON
/// `null` leaves the field at its zero value (the API sends
/// `"startCursor": null` for an empty page and `"data": null` with
/// top-level errors) instead of being a decoding error.
fn nd<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlPageInfo {
    #[serde(rename = "hasPreviousPage", deserialize_with = "nd")]
    has_previous_page: bool,
    #[serde(rename = "startCursor", deserialize_with = "nd")]
    start_cursor: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlNode {
    #[serde(deserialize_with = "nd")]
    login: String,
    #[serde(rename = "databaseId", deserialize_with = "nd")]
    database_id: i64,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlEdge {
    #[serde(rename = "starredAt")]
    starred_at: Option<GoTime>,
    #[serde(deserialize_with = "nd")]
    node: GqlNode,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlStargazers {
    #[serde(rename = "pageInfo", deserialize_with = "nd")]
    page_info: GqlPageInfo,
    #[serde(deserialize_with = "nd")]
    edges: Vec<GqlEdge>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlRepository {
    #[serde(rename = "stargazerCount", deserialize_with = "nd")]
    stargazer_count: i64,
    #[serde(deserialize_with = "nd")]
    stargazers: GqlStargazers,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlData {
    #[serde(deserialize_with = "nd")]
    repository: GqlRepository,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlError {
    #[serde(deserialize_with = "nd")]
    message: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GqlOut {
    #[serde(deserialize_with = "nd")]
    data: GqlData,
    #[serde(deserialize_with = "nd")]
    errors: Vec<GqlError>,
}

/// One page of Go `ghGraphQLStargazers`: the usable stargazers, the
/// previous-page cursor and whether one exists, the number of raw edges on
/// the page and the repository's `stargazerCount`.
struct GqlStargazersPage {
    gazers: Vec<GqlStargazer>,
    prev_cursor: String,
    has_prev: bool,
    n_edges: usize,
    star_count: i64,
}

/// Prefix of the errors a `gh_graphql_post` handler returns when trying
/// another token cannot help (Go `errGraphQLNoRetry`: the query itself is
/// rejected).
pub(crate) const GRAPHQL_NO_RETRY: &str = "graphql query rejected";

/// `gh_graphql_post` body handler: decodes a 200 response body knowing which
/// token (index) produced it.
pub(crate) type GraphQLHandler<'a> = &'a (dyn Fn(&[u8], usize) -> Result<(), String> + Sync);

/// Go `ghGraphQLPost`: POST a GraphQL payload trying the tokens round-robin
/// from `start`; `handle` decodes a 200 body (its error means: try the next
/// token, unless it starts with `GRAPHQL_NO_RETRY`). 403/429 wait for the
/// rate limit (Retry-After / X-RateLimit-Reset) up to `MaxGHAPIWaitSeconds`,
/// other statuses, transport and decode errors move on to the next token.
/// Returns the last error when no token succeeded.
pub(crate) fn gh_graphql_post(
    ctx: &Ctx,
    tokens: &[String],
    start: usize,
    what: &str,
    payload: &[u8],
    handle: GraphQLHandler<'_>,
) -> Result<(), String> {
    let graphql_url = if ctx.github_api_url.is_empty() {
        "https://api.github.com/graphql".to_string()
    } else {
        format!("{}graphql", ctx.github_api_url)
    };
    let mut err: Option<String> = None;
    let n_tokens = tokens.len();
    for k in 0..n_tokens {
        let i = (start + k) % n_tokens;
        let token = &tokens[i];
        for try_ in 1..=ctx.max_ghapi_retry {
            let auth = format!("bearer {token}");
            let resp = match github::raw_post(
                &graphql_url,
                &[
                    ("Authorization", auth.as_str()),
                    ("Content-Type", "application/json"),
                ],
                payload,
                Duration::from_secs(60),
            ) {
                Ok(r) => r,
                Err(e) => {
                    err = Some(e);
                    break;
                }
            };
            let snippet_len = resp.body.len().min(200);
            let snippet = String::from_utf8_lossy(&resp.body[..snippet_len]).to_string();
            if resp.status == 403 || resp.status == 429 {
                let mut wait = GoDuration::from_secs(10 * try_);
                if let Some(ra) = resp.header("Retry-After") {
                    if let Some(secs) = go_atoi(ra) {
                        wait = GoDuration::from_secs(secs);
                    }
                } else if let Some(xr) = resp.header("X-RateLimit-Reset") {
                    if let Some(epoch) = go_atoi(xr) {
                        let reset = DateTime::<Utc>::from_timestamp(epoch, 0).unwrap_or_default();
                        wait = time_until(reset);
                    }
                }
                if wait.0 > 0 && wait.seconds() <= ctx.max_ghapi_wait_seconds as f64 {
                    wait.sleep();
                    continue;
                }
                if ctx.ghapi_error_is_fatal {
                    fatalf!(
                        "{}: graphql rate limited, don't want to wait {}: {}",
                        what,
                        wait,
                        snippet
                    );
                }
                err = Some(format!(
                    "graphql rate limited (token {}/{}), reset in {}: {}",
                    i + 1,
                    n_tokens,
                    wait,
                    snippet
                ));
                break;
            }
            if resp.status != 200 {
                err = Some(format!(
                    "graphql status {} (token {}/{}): {}",
                    resp.status,
                    i + 1,
                    n_tokens,
                    snippet
                ));
                break;
            }
            match handle(&resp.body, i) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    let no_retry = e.starts_with(GRAPHQL_NO_RETRY);
                    err = Some(e);
                    if no_retry {
                        return Err(err.unwrap_or_default());
                    }
                    break;
                }
            }
        }
    }
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Go `ghGraphQLStargazers` - stars restore uses GraphQL: the REST
/// stargazers path returns 404 / no usable starred_at data on prod as of
/// 2026-07; GraphQL exposes starredAt directly, ordered by STARRED_AT.
/// Since 2026-06-30 GitHub returns an empty stargazers connection for
/// non-admins while `stargazerCount` still works, which is how an
/// unavailable list is told apart from a repository nobody starred.
fn gh_graphql_stargazers(
    ctx: &Ctx,
    tokens: &[String],
    org: &str,
    repo: &str,
    before: &str,
) -> Result<GqlStargazersPage, String> {
    let mut vars: BTreeMap<&str, &str> = BTreeMap::new();
    vars.insert("o", org);
    vars.insert("r", repo);
    if !before.is_empty() {
        vars.insert("b", before);
    }
    let mut payload_map: BTreeMap<&str, serde_json::Value> = BTreeMap::new();
    payload_map.insert(
        "query",
        serde_json::Value::String(
            "query($o: String!, $r: String!, $b: String) { repository(owner: $o, name: $r) { stargazerCount stargazers(last: 100, before: $b, orderBy: {field: STARRED_AT, direction: ASC}) { pageInfo { hasPreviousPage startCursor } edges { starredAt node { login databaseId } } } } }".to_string(),
        ),
    );
    payload_map.insert(
        "variables",
        serde_json::to_value(&vars).map_err(|e| e.to_string())?,
    );
    let payload = serde_json::to_vec(&payload_map).map_err(|e| e.to_string())?;
    let n_tokens = tokens.len();
    let page: Mutex<Option<GqlStargazersPage>> = Mutex::new(None);
    gh_graphql_post(
        ctx,
        tokens,
        0,
        &format!("{org}/{repo}"),
        &payload,
        &|body, token_idx| {
            let out: GqlOut = serde_json::from_slice(body).map_err(|e| go_json_error(&e))?;
            if let Some(first) = out.errors.first() {
                return Err(format!(
                    "graphql (token {}/{}): {}",
                    token_idx + 1,
                    n_tokens,
                    first.message
                ));
            }
            let star_count = out.data.repository.stargazer_count;
            let sg = out.data.repository.stargazers;
            let n_edges = sg.edges.len();
            let mut gazers = Vec::new();
            for edge in sg.edges {
                let starred_at = match edge.starred_at {
                    Some(t) => t,
                    None => continue,
                };
                if edge.node.database_id <= 0 || edge.node.login.is_empty() {
                    continue;
                }
                gazers.push(GqlStargazer {
                    starred_at,
                    login: edge.node.login,
                    id: edge.node.database_id,
                });
            }
            *page.lock().unwrap_or_else(|p| p.into_inner()) = Some(GqlStargazersPage {
                gazers,
                prev_cursor: sg.page_info.start_cursor,
                has_prev: sg.page_info.has_previous_page,
                n_edges,
                star_count,
            });
            Ok(())
        },
    )?;
    Ok(page
        .into_inner()
        .unwrap_or_else(|p| p.into_inner())
        .unwrap_or(GqlStargazersPage {
            gazers: Vec::new(),
            prev_cursor: String::new(),
            has_prev: false,
            n_edges: 0,
            star_count: 0,
        }))
}

/// Go `encoding/json` unmarshal error text for a serde error.
pub(crate) fn go_json_error(e: &serde_json::Error) -> String {
    if e.is_eof() {
        "unexpected end of JSON input".to_string()
    } else {
        format!("invalid character in JSON input: {e}")
    }
}

fn restore_stars_repo(job: &RepoJob<'_>, stats: &mut RestoreStats) {
    let (c, ctx) = (job.c, job.ctx);
    let tokens = gh_tokens(ctx);
    if tokens.is_empty() {
        printf!(
            "{}: stars restore needs GHA2DB_GITHUB_OAUTH token(s), skipping\n",
            job.org_repo
        );
        return;
    }
    let mut before = String::new();
    for page in 1..=RESTORE_PAGE_CAP {
        let GqlStargazersPage {
            gazers,
            prev_cursor: prev,
            has_prev,
            n_edges,
            star_count,
        } = match gh_graphql_stargazers(ctx, &tokens, job.org, job.repo, &before) {
            Ok(v) => v,
            Err(e) => {
                printf!("{}: stargazers graphql: {}, skipping\n", job.org_repo, e);
                return;
            }
        };
        stats.pages += 1;
        if page == 1 && n_edges == 0 && star_count > 0 {
            // the repository has stars but GitHub returns none: the list is restricted, not empty
            stats.unavailable += 1;
            if ctx.debug > 0 {
                printf!(
                    "{}: stargazer list unavailable ({} stars), skipping\n",
                    job.org_repo,
                    star_count
                );
            }
            return;
        }
        let mut any_recent = false;
        for g in gazers {
            if g.starred_at.utc() < job.recent_dt {
                continue;
            }
            any_recent = true;
            stats.checked += 1;
            if star_present(c, ctx, g.id, job.org_repo, job.repo_id, g.starred_at) {
                continue;
            }
            let star = Stargazer {
                starred_at: Some(Timestamp(g.starred_at.utc())),
                user: Some(User::id_login(g.id, &g.login)),
            };
            let (name, oid) = name_at(job, g.starred_at.utc());
            let (_, ok) = restore_star(
                c,
                ctx,
                &name,
                job.repo_id,
                &oid,
                Some(&star),
                job.maybe_hide,
            );
            if ok {
                stats.restored += 1;
                stats.mark(g.starred_at.utc());
            }
        }
        if !any_recent || !has_prev {
            break;
        }
        before = prev;
    }
}

fn restore_reviews_repo(job: &RepoJob<'_>, stats: &mut RestoreStats) {
    let (gc, c, ctx) = (job.gc, job.c, job.ctx);
    let mut pr_numbers: Vec<i64> = Vec::new();
    let mut opt = PullRequestListOptions {
        state: "all".to_string(),
        sort: "updated".to_string(),
        direction: "desc".to_string(),
        list: ListOptions {
            per_page: 100,
            page: 0,
        },
        ..Default::default()
    };
    for page in 1..=RESTORE_PAGE_CAP {
        opt.list.page = page;
        let mut older = false;
        let more = api_page(ctx, &format!("{} PRs", job.org_repo), &mut || {
            let r = gc.call(|cl| cl.pull_requests_list(job.org, job.repo, &opt));
            if page_failed(&r) {
                return (r.response, false, r.error);
            }
            stats.pages += 1;
            for pr in r.value.unwrap_or_default() {
                let number = match pr.number {
                    Some(n) => n,
                    None => continue,
                };
                if pr
                    .updated_at
                    .map(|t| t.utc() < job.recent_dt)
                    .unwrap_or(false)
                {
                    older = true;
                    break;
                }
                pr_numbers.push(number);
            }
            let resp = r.response.expect("checked above");
            let more = resp.next_page != 0;
            (Some(resp), more, None)
        });
        if !more || older {
            break;
        }
    }
    for number in pr_numbers {
        let mut ropt = ListOptions {
            per_page: 100,
            page: 0,
        };
        for page in 1..=RESTORE_PAGE_CAP {
            ropt.page = page;
            let more = api_page(
                ctx,
                &format!("{}#{} reviews", job.org_repo, number),
                &mut || {
                    let r = gc
                        .call(|cl| cl.pull_requests_list_reviews(job.org, job.repo, number, ropt));
                    if page_failed(&r) {
                        return (r.response, false, r.error);
                    }
                    stats.pages += 1;
                    for rev in r.value.unwrap_or_default() {
                        let (rid, submitted_at) = match (rev.id, rev.submitted_at) {
                            (Some(id), Some(t)) => (id, t),
                            _ => continue,
                        };
                        stats.checked += 1;
                        if id_present(c, ctx, "gha_reviews", "PullRequestReviewEvent", rid) {
                            continue;
                        }
                        let (name, oid) = name_at(job, submitted_at.utc());
                        let (eid, ok) = restore_review(
                            c,
                            ctx,
                            &name,
                            job.repo_id,
                            &oid,
                            number,
                            Some(&rev),
                            job.maybe_hide,
                        );
                        if ok {
                            stats.restored += 1;
                            stats.mark(submitted_at.utc());
                            stats.eids.push(eid);
                        }
                    }
                    let resp = r.response.expect("checked above");
                    let more = resp.next_page != 0;
                    (Some(resp), more, None)
                },
            );
            if !more {
                break;
            }
        }
    }
}

fn restore_forks_repo(job: &RepoJob<'_>, stats: &mut RestoreStats) {
    let (gc, c, ctx) = (job.gc, job.c, job.ctx);
    let mut opt = RepositoryListForksOptions {
        sort: "newest".to_string(),
        list: ListOptions {
            per_page: 100,
            page: 0,
        },
    };
    for page in 1..=RESTORE_PAGE_CAP {
        opt.list.page = page;
        let mut older = false;
        let more = api_page(ctx, &format!("{} forks", job.org_repo), &mut || {
            let r = gc.call(|cl| cl.repositories_list_forks(job.org, job.repo, &opt));
            if page_failed(&r) {
                return (r.response, false, r.error);
            }
            stats.pages += 1;
            for fork in r.value.unwrap_or_default() {
                let fid = match fork.id {
                    Some(id) => id,
                    None => continue,
                };
                if fork
                    .created_at
                    .map(|t| t.0 < job.recent_dt)
                    .unwrap_or(false)
                {
                    older = true;
                    break;
                }
                stats.checked += 1;
                if fork_present(c, ctx, fid) {
                    continue;
                }
                let (name, oid) = match fork.created_at {
                    Some(t) => name_at(job, t.0),
                    None => (job.org_repo.to_string(), job.org_id.clone()),
                };
                let (_, ok) = restore_fork(
                    c,
                    ctx,
                    &name,
                    job.repo_id,
                    &oid,
                    Some(&fork),
                    job.maybe_hide,
                );
                if ok {
                    stats.restored += 1;
                    stats.mark(fork.created_at.expect("checked by the restore").0);
                }
            }
            let resp = r.response.expect("checked above");
            let more = resp.next_page != 0;
            (Some(resp), more, None)
        });
        if !more || older {
            break;
        }
    }
}

fn restore_releases_repo(job: &RepoJob<'_>, stats: &mut RestoreStats) {
    let (gc, c, ctx) = (job.gc, job.c, job.ctx);
    let mut opt = ListOptions {
        per_page: 100,
        page: 0,
    };
    for page in 1..=RESTORE_PAGE_CAP {
        opt.page = page;
        let mut older = false;
        let more = api_page(ctx, &format!("{} releases", job.org_repo), &mut || {
            let r = gc.call(|cl| cl.repositories_list_releases(job.org, job.repo, opt));
            if page_failed(&r) {
                return (r.response, false, r.error);
            }
            stats.pages += 1;
            for rel in r.value.unwrap_or_default() {
                let (rid, created_at) = match (rel.id, rel.created_at) {
                    (Some(id), Some(t)) => (id, t),
                    _ => continue,
                };
                let rel_dt = rel.published_at.unwrap_or(created_at).0;
                if rel_dt < job.recent_dt {
                    older = true;
                    break;
                }
                stats.checked += 1;
                if id_present(c, ctx, "gha_releases", "ReleaseEvent", rid) {
                    continue;
                }
                let (name, oid) = name_at(job, rel_dt);
                let (_, ok) =
                    restore_release(c, ctx, &name, job.repo_id, &oid, Some(&rel), job.maybe_hide);
                if ok {
                    stats.restored += 1;
                    stats.mark(rel_dt);
                }
            }
            let resp = r.response.expect("checked above");
            let more = resp.next_page != 0;
            (Some(resp), more, None)
        });
        if !more || older {
            break;
        }
    }
}

pub fn sync_comments(ctx: &mut Ctx) -> RestoreStats {
    restore_pass(ctx, ApiPass::Comments, &restore_comments_repo)
}

pub fn sync_reviews(ctx: &mut Ctx) -> RestoreStats {
    restore_pass(ctx, ApiPass::Reviews, &restore_reviews_repo)
}

pub fn sync_forks(ctx: &mut Ctx) -> RestoreStats {
    restore_pass(ctx, ApiPass::Forks, &restore_forks_repo)
}

pub fn sync_stars(ctx: &mut Ctx) -> RestoreStats {
    restore_pass(ctx, ApiPass::Stars, &restore_stars_repo)
}

pub fn sync_releases(ctx: &mut Ctx) -> RestoreStats {
    restore_pass(ctx, ApiPass::Releases, &restore_releases_repo)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tests of the calls given up share the process-wide list.
    static FAILURES_LOCK: Mutex<()> = Mutex::new(());

    fn reset_api_failures() {
        API_FAILURES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
    }

    fn retry_ctx(retries: i64, max_wait: i64) -> Ctx {
        Ctx {
            max_ghapi_retry: retries,
            max_ghapi_wait_seconds: max_wait,
            ..Ctx::default()
        }
    }

    /// The pause before the next try: 2, 4, 8, … seconds, never more than
    /// `GHA2DB_MAX_GHAPI_WAIT`, none after the last try (the cases of Go `TestAPIRetryPause`).
    #[test]
    fn api_retry_pause_grows_up_to_the_limit() {
        let cases: Vec<(i64, i64, Vec<u64>)> = vec![
            // the defaults: 34 seconds in total
            (6, 10, vec![2, 4, 8, 10, 10, 0]),
            (6, 0, vec![0, 0, 0, 0, 0, 0]),
            (6, 3, vec![2, 3, 3, 3, 3, 0]),
            (3, 3600, vec![2, 4, 0]),
            (1, 10, vec![0]),
            (8, 100, vec![2, 4, 8, 16, 32, 64, 100, 0]),
            (2, -5, vec![0, 0]),
        ];
        for (index, (retries, max_wait, expected)) in cases.iter().enumerate() {
            let ctx = retry_ctx(*retries, *max_wait);
            let got: Vec<u64> = (1..=*retries)
                .map(|try_| api_retry_pause(&ctx, try_).as_secs())
                .collect();
            assert_eq!(&got, expected, "test number {}", index + 1);
        }
        let ctx = retry_ctx(100, 7);
        for try_ in [0, -1, 40, 64, 99] {
            let expected = if try_ < 1 { 0 } else { 7 };
            assert_eq!(
                api_retry_pause(&ctx, try_).as_secs(),
                expected,
                "try {try_}"
            );
        }
    }

    /// The calls given up are counted, the first ten are named (Go `TestAPIFailuresLine`).
    #[test]
    fn api_failures_line_names_the_first_ten() {
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let _lock = FAILURES_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        reset_api_failures();
        assert_eq!(api_failures_line(), None);
        // named in alphabetical order whatever thread reported first
        api_failed("org/repo pull request 195");
        api_failed("org/repo issue events");
        assert_eq!(
            api_failures_line(),
            Some((
                "ghapi2db: 2 GitHub API call(s) failed after all retries, the data may be incomplete: org/repo issue events; org/repo pull request 195".to_string(),
                2
            ))
        );
        for _ in 0..11 {
            api_failed("a");
        }
        let (line, n) = api_failures_line().unwrap();
        assert_eq!(n, 13);
        assert!(
            line.ends_with(": a; a; a; a; a; a; a; a; a; a and 3 more"),
            "{line}"
        );
        assert_eq!(line.matches(';').count(), API_FAILURES_SHOWN - 1, "{line}");
        reset_api_failures();
    }

    /// After `API_FAILURES_PATIENCE` calls were given up in a run a failing call is not tried
    /// again (Go `TestAPIRetryAllowed`).
    #[test]
    fn api_retry_allowed_until_the_limit() {
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let _lock = FAILURES_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        reset_api_failures();
        for i in 0..API_FAILURES_PATIENCE {
            assert!(
                api_retry_allowed(),
                "{i} call(s) given up: a failing call must still be tried again"
            );
            api_failed("org/repo PRs");
        }
        for i in 0..3 {
            assert!(
                !api_retry_allowed(),
                "{} calls given up: a failing call must not be tried again",
                API_FAILURES_PATIENCE + i
            );
            api_failed("org/repo PRs");
        }
        assert_eq!(
            api_failures_line().map(|(_, n)| n),
            Some(API_FAILURES_PATIENCE + 3)
        );
        reset_api_failures();
    }

    /// `api_page` tries an HTTP 5xx answer, a 401 and a call without any answer again; what it
    /// gives up is remembered (the cases of Go `TestAPIPageRetries`).
    #[test]
    fn api_page_retries_server_errors() {
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let _lock = FAILURES_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let answer = |status: u16| {
            Some(Response {
                status,
                ..Response::default()
            })
        };
        let api_err = |status: u16| {
            Some(Error::Api {
                method: "GET".to_string(),
                url: "/x".to_string(),
                status,
                message: String::new(),
                errors: Vec::new(),
                documentation_url: String::new(),
            })
        };
        let no_answer = || {
            Some(Error::Url {
                op: "Get".to_string(),
                url: "https://api.github.com/x".to_string(),
                cause: "EOF".to_string(),
            })
        };
        type Steps = Vec<PageResult>;
        // name, tries, the answers, expected result, expected calls, expected failures
        type Case = (&'static str, i64, Steps, bool, usize, Vec<&'static str>);
        let cases: Vec<Case> = vec![
            (
                "works at once",
                3,
                vec![(answer(200), true, None)],
                true,
                1,
                vec![],
            ),
            (
                "503 twice, then the page",
                3,
                vec![
                    (answer(503), false, api_err(503)),
                    (answer(503), false, api_err(503)),
                    (answer(200), true, None),
                ],
                true,
                3,
                vec![],
            ),
            (
                "504, then the last page",
                6,
                vec![
                    (answer(504), false, api_err(504)),
                    (answer(200), false, None),
                ],
                false,
                2,
                vec![],
            ),
            (
                "no answer, then the page",
                3,
                vec![(None, false, no_answer()), (answer(200), true, None)],
                true,
                2,
                vec![],
            ),
            (
                "503 on every try",
                3,
                vec![
                    (answer(503), false, api_err(503)),
                    (answer(503), false, api_err(503)),
                    (answer(503), false, api_err(503)),
                ],
                false,
                3,
                vec!["org/repo PRs"],
            ),
            (
                "no answer on every try",
                2,
                vec![(None, false, no_answer()), (None, false, no_answer())],
                false,
                2,
                vec!["org/repo PRs"],
            ),
            (
                "500, no answer, 502: given up",
                3,
                vec![
                    (answer(500), false, api_err(500)),
                    (None, false, no_answer()),
                    (answer(502), false, api_err(502)),
                ],
                false,
                3,
                vec!["org/repo PRs"],
            ),
            (
                "one try only",
                1,
                vec![(answer(503), false, api_err(503))],
                false,
                1,
                vec!["org/repo PRs"],
            ),
            (
                "404 is no failure",
                3,
                vec![(answer(404), false, api_err(404))],
                false,
                1,
                vec![],
            ),
            (
                "410 is no failure",
                3,
                vec![(answer(410), false, api_err(410))],
                false,
                1,
                vec![],
            ),
            (
                "422 is skipped at once",
                3,
                vec![(answer(422), false, api_err(422))],
                false,
                1,
                vec![],
            ),
            (
                "an error with an answer is skipped at once",
                3,
                vec![(
                    answer(200),
                    false,
                    Some(Error::Json {
                        go_type: "*json.SyntaxError",
                        message: "invalid character".to_string(),
                    }),
                )],
                false,
                1,
                vec![],
            ),
        ];
        // name, the calls given up earlier in the run, then as above
        type LimitCase = (
            &'static str,
            usize,
            i64,
            Steps,
            bool,
            usize,
            Vec<&'static str>,
        );
        let limit_cases: Vec<LimitCase> = vec![
            // "Bad credentials" for a good token: the next try uses another token
            (
                "401, then the page",
                0,
                3,
                vec![
                    (answer(401), false, api_err(401)),
                    (answer(200), true, None),
                ],
                true,
                2,
                vec![],
            ),
            (
                "401 on every try",
                0,
                2,
                vec![
                    (answer(401), false, api_err(401)),
                    (answer(401), false, api_err(401)),
                ],
                false,
                2,
                vec!["org/repo PRs"],
            ),
            // GitHub is not answering: after API_FAILURES_PATIENCE calls given up a failing call
            // is not tried again
            (
                "one call left before the limit: all tries",
                API_FAILURES_PATIENCE - 1,
                2,
                vec![
                    (answer(503), false, api_err(503)),
                    (answer(503), false, api_err(503)),
                ],
                false,
                2,
                vec!["org/repo PRs"],
            ),
            (
                "503 at the limit: one try",
                API_FAILURES_PATIENCE,
                3,
                vec![(answer(503), false, api_err(503))],
                false,
                1,
                vec!["org/repo PRs"],
            ),
            (
                "401 at the limit: one try",
                API_FAILURES_PATIENCE,
                3,
                vec![(answer(401), false, api_err(401))],
                false,
                1,
                vec!["org/repo PRs"],
            ),
            (
                "no answer at the limit: one try",
                API_FAILURES_PATIENCE + 5,
                3,
                vec![(None, false, no_answer())],
                false,
                1,
                vec!["org/repo PRs"],
            ),
            (
                "a call that works at the limit",
                API_FAILURES_PATIENCE,
                3,
                vec![(answer(200), true, None)],
                true,
                1,
                vec![],
            ),
            (
                "404 at the limit is no failure",
                API_FAILURES_PATIENCE,
                3,
                vec![(answer(404), false, api_err(404))],
                false,
                1,
                vec![],
            ),
        ];
        let all_cases = cases
            .into_iter()
            .map(|(name, retries, steps, expected, calls, failures)| {
                (name, 0usize, retries, steps, expected, calls, failures)
            })
            .chain(limit_cases);
        for (index, (name, lost, retries, steps, expected, expected_calls, failures)) in
            all_cases.enumerate()
        {
            reset_api_failures();
            for _ in 0..lost {
                api_failed("earlier");
            }
            let ctx = retry_ctx(retries, 0);
            let mut steps = steps.into_iter();
            let mut calls = 0;
            let got = api_page(&ctx, "org/repo PRs", &mut || {
                calls += 1;
                steps.next().expect("more calls than answers")
            });
            let recorded = API_FAILURES.lock().unwrap_or_else(|p| p.into_inner())[lost..].to_vec();
            assert_eq!(
                (got, calls, recorded),
                (
                    expected,
                    expected_calls,
                    failures.iter().map(|f| f.to_string()).collect::<Vec<_>>()
                ),
                "test number {} ({name})",
                index + 1
            );
        }
        reset_api_failures();
    }

    /// `api_page_stop` asks about every HTTP 5xx or 401 answer before it is handled: a stopped
    /// call is not tried again and is not remembered as failed; everything else is `api_page`
    /// (the cases of Go `TestAPIPageStop`).
    #[test]
    fn api_page_stop_asks_about_server_errors() {
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let _lock = FAILURES_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let answer = |status: u16| {
            Some(Response {
                status,
                ..Response::default()
            })
        };
        let api_err = |status: u16| {
            Some(Error::Api {
                method: "GET".to_string(),
                url: "/x".to_string(),
                status,
                message: String::new(),
                errors: Vec::new(),
                documentation_url: String::new(),
            })
        };
        let no_answer = || {
            Some(Error::Url {
                op: "Get".to_string(),
                url: "https://api.github.com/x".to_string(),
                cause: "EOF".to_string(),
            })
        };
        // stop on the gateway answers, like the events feed does
        #[derive(Clone, Copy)]
        enum Stop {
            TooBig,
            Never,
            None,
        }
        const INFO: &str = "org/repo events page 1";
        // name, the calls given up earlier, stop, the answers, expected result, expected calls,
        // the statuses stop was asked about, expected failures
        type Case = (
            &'static str,
            usize,
            Stop,
            Vec<PageResult>,
            bool,
            usize,
            Vec<u16>,
            Vec<&'static str>,
        );
        let e503 = || (answer(503), false, api_err(503));
        let e502 = || (answer(502), false, api_err(502));
        let cases: Vec<Case> = vec![
            (
                "502: stopped at once",
                0,
                Stop::TooBig,
                vec![e502()],
                false,
                1,
                vec![502],
                vec![],
            ),
            (
                "504: stopped at once",
                0,
                Stop::TooBig,
                vec![(answer(504), false, api_err(504))],
                false,
                1,
                vec![504],
                vec![],
            ),
            (
                "503 is tried again, the 502 after it stops",
                0,
                Stop::TooBig,
                vec![e503(), e502()],
                false,
                2,
                vec![503, 502],
                vec![],
            ),
            (
                "500 and 503 are tried again",
                0,
                Stop::TooBig,
                vec![
                    (answer(500), false, api_err(500)),
                    e503(),
                    (answer(200), true, None),
                ],
                true,
                3,
                vec![500, 503],
                vec![],
            ),
            (
                "503 on every try is given up",
                0,
                Stop::TooBig,
                vec![e503(), e503(), e503()],
                false,
                3,
                vec![503, 503, 503],
                vec![INFO],
            ),
            (
                "401 is asked about too",
                0,
                Stop::TooBig,
                vec![
                    (answer(401), false, api_err(401)),
                    (answer(200), false, None),
                ],
                false,
                2,
                vec![401],
                vec![],
            ),
            (
                "a page that works is not asked about",
                0,
                Stop::TooBig,
                vec![(answer(200), true, None)],
                true,
                1,
                vec![],
                vec![],
            ),
            (
                "404, 422, no answer are not asked about",
                0,
                Stop::TooBig,
                vec![
                    (None, false, no_answer()),
                    (answer(422), false, api_err(422)),
                ],
                false,
                2,
                vec![],
                vec![],
            ),
            (
                "404 is not asked about",
                0,
                Stop::TooBig,
                vec![(answer(404), false, api_err(404))],
                false,
                1,
                vec![],
                vec![],
            ),
            (
                "stop that says no: 502 on every try is given up",
                0,
                Stop::Never,
                vec![e502(), e502(), e502()],
                false,
                3,
                vec![502, 502, 502],
                vec![INFO],
            ),
            (
                "no stop function: 502 on every try is given up",
                0,
                Stop::None,
                vec![e502(), e502(), e502()],
                false,
                3,
                vec![],
                vec![INFO],
            ),
            // GitHub is not answering (API_FAILURES_PATIENCE): a 502 still stops without a
            // failure, a 503 is one try
            (
                "502 at the limit: stopped, no failure",
                API_FAILURES_PATIENCE,
                Stop::TooBig,
                vec![e502()],
                false,
                1,
                vec![502],
                vec![],
            ),
            (
                "503 at the limit: one try",
                API_FAILURES_PATIENCE,
                Stop::TooBig,
                vec![e503()],
                false,
                1,
                vec![503],
                vec![INFO],
            ),
        ];
        for (
            index,
            (name, lost, stop, steps, expected, expected_calls, expected_asked, failures),
        ) in cases.into_iter().enumerate()
        {
            reset_api_failures();
            for _ in 0..lost {
                api_failed("earlier");
            }
            let ctx = retry_ctx(3, 0);
            let mut steps = steps.into_iter();
            let mut calls = 0;
            let mut asked: Vec<u16> = Vec::new();
            let mut ask = |resp: &Response| {
                asked.push(resp.status);
                match stop {
                    Stop::TooBig => resp.status == 502 || resp.status == 504,
                    _ => false,
                }
            };
            let stop_fn: Option<&mut dyn FnMut(&Response) -> bool> = match stop {
                Stop::None => None,
                _ => Some(&mut ask),
            };
            let got = api_page_stop(
                &ctx,
                INFO,
                &mut || {
                    calls += 1;
                    steps.next().expect("more calls than answers")
                },
                stop_fn,
            );
            let recorded = API_FAILURES.lock().unwrap_or_else(|p| p.into_inner())[lost..].to_vec();
            assert_eq!(
                (got, calls, asked, recorded),
                (
                    expected,
                    expected_calls,
                    expected_asked,
                    failures.iter().map(|f| f.to_string()).collect::<Vec<_>>()
                ),
                "test number {} ({name})",
                index + 1
            );
        }
        reset_api_failures();
    }
}
