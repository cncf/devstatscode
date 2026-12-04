//! Common constants — port of `const.go`.

pub const TODAY: &str = "today";
pub const DEFAULT_DATA_DIR: &str = "/etc/gha2db/";
pub const RETRY: &str = "retry";
pub const PASSWORD: &str = "password";
pub const GHA_ADMIN: &str = "gha_admin";
pub const QUARTER: &str = "quarter";
pub const NOW: &str = "now";
pub const GHA: &str = "gha";
pub const LOCALHOST: &str = "localhost";
/// Go `GHArchiveURL`: default GH Archive base URL (gha2db downloads `<base>YYYY-MM-DD-H.json.gz`).
pub const GHARCHIVE_URL: &str = "http://data.gharchive.org/";
/// Go `OpenDiggerURL`: default OpenDigger archive base URL — a GH Archive compatible hourly
/// archive of the public GitHub events OpenDigger observed; gha2db reads
/// `<base>YYYY-MM-DD-H.json.gz` from it as the second event source and stores the union of
/// both archives (an event id the database already has is skipped).
pub const OPENDIGGER_URL: &str = "https://gharchive.open-digger.net/";
/// Go `OpenDiggerFirstHour`: the first hour OpenDigger publishes (RFC 3339, UTC), no earlier
/// hour is ever requested.
pub const OPENDIGGER_FIRST_HOUR: &str = "2026-09-06T00:00:00Z";
/// Go `OpenDiggerMaxAgeHours`: an OpenDigger file holds the events OBSERVED in its hour (GH
/// Archive: created in its hour). Pushes arrive up to about 2 days late; GitHub also stamps
/// some events with a creation time weeks or years back: an event created more than this
/// many hours before the hour of its file is not stored.
pub const OPENDIGGER_MAX_AGE_HOURS: i64 = 168;
/// Go `OpenDiggerLookbackHours`: an hour OpenDigger did not publish is requested again by
/// every run until it is this many hours older than the newest hour processed (hours newer
/// than the newest processed one are always requested).
pub const OPENDIGGER_LOOKBACK_HOURS: i64 = 168;
/// Go `LateDataHours`: gha2db_sync, default for `GHA2DB_LATE_DATA_HOURS`. Events and commits
/// are added to hours whose time series were already calculated (OpenDigger delivers pushes,
/// branch events and review comments up to about 33 hours late; ghapi2db, get_repos and
/// reconcile_dbs restore events of earlier hours): the series are calculated again from the
/// oldest hour that holds other events or commits than it was calculated from, when it is at
/// most this many hours before the newest calculated one.
pub const LATE_DATA_HOURS: i64 = 48;
/// Go `OpenDiggerTimeoutFactor`: an OpenDigger hour is hundreds of MB — its answer has to
/// start within the GH Archive time limit of the attempt (attempt number *
/// `GHA2DB_HTTP_TIMEOUT` minutes), the whole file gets this many times as long.
pub const OPENDIGGER_TIMEOUT_FACTOR: i64 = 5;
pub const DEVSTATS: &str = "devstats";
pub const DEVSTATS_CODE: &str = "devstatscode";
pub const TIMEOUT_ERROR: &str = "{\"error\":\"timeout\"}\n";
pub const ENGINE_IS_CLOSED_ERROR: &str = "engine is closed";
pub const LOCAL_GIT_SCRIPTS: &str = "./git/";
pub const METRICS: &str = "metrics/";
pub const UNSET: &str = "{{unset}}";
pub const TIME_COL: &str = "time";
pub const SERIES_COL: &str = "series";
pub const PERIOD_COL: &str = "period";
pub const NULL: &str = "null";
pub const HIDE_CFG_FILE: &str = "hide/hide.csv";
pub const ALL: &str = "all";
pub const ALL_CAP: &str = "All";
pub const KUBERNETES: &str = "kubernetes";

/// Artificial (GitHub API sourced) event id base: 2^48.
/// Issue/PR timeline events use `ARTIFICIAL_ID_BASE + REST event id`.
/// API-restored object classes below get uniform 4e12-wide sub-bands.
pub const ARTIFICIAL_ID_BASE: i64 = 281_474_976_710_656;
/// API-restored issue comments.
pub const ARTIFICIAL_COMMENT_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 4_000_000_000_000;
/// API-restored PR review comments.
pub const ARTIFICIAL_REVIEW_COMMENT_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 8_000_000_000_000;
/// API-restored commit comments.
pub const ARTIFICIAL_COMMIT_COMMENT_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 12_000_000_000_000;
/// API-restored PR reviews.
pub const ARTIFICIAL_REVIEW_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 16_000_000_000_000;
/// API-restored forks.
pub const ARTIFICIAL_FORK_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 20_000_000_000_000;
/// API-restored releases.
pub const ARTIFICIAL_RELEASE_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 24_000_000_000_000;
/// Synthesized issue lifecycle events: `+ 2*id + 0` opened, `+ 2*id + 1` closed.
pub const ARTIFICIAL_ISSUE_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 28_000_000_000_000;
/// Synthesized pull request lifecycle events: `+ 2*id + 0` opened, `+ 2*id + 1` closed.
pub const ARTIFICIAL_PR_ID_BASE: i64 = ARTIFICIAL_ID_BASE + 32_000_000_000_000;
/// Event ids >= this are 'sync' events; artificial sub-bands must stay below.
pub const SYNC_EVENT_ID_THRESHOLD: i64 = 329_900_000_000_000;
/// Go `ArtificialTwinTolerance`: seconds — a native `closed`/`merged` event and the
/// artificial `closed` event of the same issue or pull request are the same closure when
/// their times differ by no more than this (see `eventid::artificial_twin_id`).
pub const ARTIFICIAL_TWIN_TOLERANCE: i64 = 300;
/// Width of one native (GitHub sourced) event id band: 10^12 (Go `NativeIDBandBase`).
/// GitHub restarted its event id sequence on 2025-10-09 and since then allocates ids
/// from two independent sequences (Push/Create/Delete vs every other type) that reuse
/// the 2016-2025 ids and each other's ids; native events created at/after the epoch
/// of a [`crate::eventid::NATIVE_ID_BAND_RULES`] rule are stored as
/// `raw id + band * NATIVE_ID_BAND_BASE` (band 0 = raw id for everything older, so
/// history is untouched). 2^48 / 10^12 = 281 bands fit below [`ARTIFICIAL_ID_BASE`],
/// so banded ids stay 'native' (`0 < id < 2^48`) for every consumer.
pub const NATIVE_ID_BAND_BASE: i64 = 1_000_000_000_000;

pub const ABUSE: &str = "abuse";
pub const NOT_FOUND: &str = "not_found";
pub const ISSUE_IS_DELETED: &str = "issue_is_deleted";
pub const MOVED_PERMANENTLY: &str = "moved_permanently";
/// Go `ServerError`: a GitHub API call failed in a way worth another try — an HTTP 5xx answer
/// or no answer at all (`classify_possible_error`; `handle_possible_error` returns it for a 502).
pub const SERVER_ERROR: &str = "server_error";
/// Go `APIError`: any other GitHub API error that `classify_possible_error` has no rule for.
pub const API_ERROR: &str = "api_error";
pub const MERGED: &str = "merged";
pub const INVALID_CATALOG_NAME: &str = "invalid_catalog_name";
pub const NIL: &str = "(nil)";
pub const RECONNECT: &str = "reconnect";
pub const OK: &str = "ok";
pub const REPO_NAMES_QUERY: &str =
    "select distinct name from gha_repos where name like '%_/_%' and name not like '%/%/%'";
pub const GITHUB_ID_CONTRIBUTIONS: &str = "GithubIDContributions";
pub const DEV_ACT_CNT: &str = "DevActCnt";
pub const DEV_ACT_CNT_COMP: &str = "DevActCntComp";
pub const COM_CONTRIB_REPO_GRP: &str = "ComContribRepoGrp";
pub const COMPANIES_TABLE: &str = "CompaniesTable";
pub const COM_STATS_REPO_GRP: &str = "ComStatsRepoGrp";
pub const HEALTH: &str = "Health";
pub const EVENTS: &str = "Events";
pub const LIST_APIS: &str = "ListAPIs";
pub const CUMULATIVE_COUNTS: &str = "CumulativeCounts";
pub const LIST_PROJECTS: &str = "ListProjects";
pub const REPO_GROUPS: &str = "RepoGroups";
pub const RANGES: &str = "Ranges";
pub const REPOS: &str = "Repos";
pub const COUNTRIES: &str = "Countries";
pub const COMPANIES: &str = "Companies";
pub const SITE_STATS: &str = "SiteStats";
pub const DAY: &str = "day";
pub const WEEK: &str = "week";
pub const HOUR: &str = "hour";
pub const MONTH: &str = "month";
pub const YEAR: &str = "year";
/// ID of the 'ghost' placeholder actor GitHub uses for deleted accounts.
pub const GHOST_ACTOR_ID: i64 = 10137;
/// Login of the 'ghost' placeholder actor GitHub uses for deleted accounts.
pub const GHOST_ACTOR_LOGIN: &str = "ghost";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artificial_bands_are_below_sync_threshold() {
        assert_eq!(ARTIFICIAL_ID_BASE, 1i64 << 48);
        for base in [
            ARTIFICIAL_COMMENT_ID_BASE,
            ARTIFICIAL_REVIEW_COMMENT_ID_BASE,
            ARTIFICIAL_COMMIT_COMMENT_ID_BASE,
            ARTIFICIAL_REVIEW_ID_BASE,
            ARTIFICIAL_FORK_ID_BASE,
            ARTIFICIAL_RELEASE_ID_BASE,
            ARTIFICIAL_ISSUE_ID_BASE,
            ARTIFICIAL_PR_ID_BASE,
        ] {
            assert!(base > ARTIFICIAL_ID_BASE);
            assert!(base + 4_000_000_000_000 <= SYNC_EVENT_ID_THRESHOLD);
        }
    }
}
