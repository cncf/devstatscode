//! `gha2db` — Rust port of `cmd/gha2db/gha2db.go`: downloads the hourly
//! GH Archive JSON dumps for the requested `[from, to]` hour range, keeps the
//! events of the project's organisations/repositories and writes them (and
//! all their nested objects) into the PostgreSQL database. The old (2012–2014)
//! and the current GH Archive formats are both supported (`GHA2DB_OLDFMT`).
//! After the GH Archive hours the run reads the OpenDigger hours too (the
//! second event source, see [`opendigger`]): the database gets the union of
//! both archives.

mod gz;
mod roles;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read};
use std::sync::mpsc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use chrono::{DateTime, Local, TimeZone, Timelike, Utc};
use devstatscode::broken_json::{is_plain_line, recover_json_chunks, JsonChunk};
use devstatscode::consts::{
    GHARCHIVE_URL, HIDE_CFG_FILE, NOW, OPENDIGGER_FIRST_HOUR, OPENDIGGER_LOOKBACK_HOURS,
    OPENDIGGER_MAX_AGE_HOURS, OPENDIGGER_TIMEOUT_FACTOR, OPENDIGGER_URL, TODAY,
};
use devstatscode::context::GoRegex;
use devstatscode::error::{defer, exit_on_panic, fatal_on_error};
use devstatscode::eventid::{artificial_twin_id, artificial_twin_time_match, native_event_id};
use devstatscode::gha::{
    actor_hit, make_old_repo_name, parse_go_rfc3339, repo_hit, Event, EventOld, SkipDatesList,
};
use devstatscode::hash::hash_strings;
use devstatscode::json::{pretty_print_json, try_write_file_0644, write_file_0644};
use devstatscode::map::{strings_map_to_set, strings_set_keys};
use devstatscode::pg::api::{
    exec_sql, exec_sql_with_err, insert_ignore, n_value, query_sql_with_err, table_exists,
    widen_commit_id_columns,
};
use devstatscode::pg::{fatal_on_pg_err, pg_conn, PgConn, SqlArg};
use devstatscode::restore::run_event_ids_postprocess;
use devstatscode::string::{get_hidden, maybe_hide_func, safe_utf8_bytes};
use devstatscode::threads::get_threads_num;
use devstatscode::time::{
    day_start, format_go_duration, to_gha_date, to_ymdh_date, to_ymdhms_date, wall_as_utc,
};
use devstatscode::{fatal_on_err, gofmt, printf, rng, signal, yamlv2, Ctx};

use devstatscode::ghawriter::{write_to_db, write_to_db_old_fmt, MaybeHide};

/// One processed hour with Go's rendering of it. `time.Parse(RFC3339,
/// "…+00:00")` yields a `time.Local` value (printed `+0000 UTC`) only when
/// the local zone offset is 0 at that instant, a nameless fixed zone (printed
/// `+0000 +0000`) otherwise; the `today`/`now` keywords go through `DayStart`
/// and are plain UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct HourDt {
    dt: DateTime<Utc>,
    named: bool,
}

impl HourDt {
    /// `time.Parse(time.RFC3339, fmt.Sprintf("%sT%02d:00:00+00:00", date, hour))`.
    fn parse(date: &str, hour: i64) -> Result<Self, String> {
        let t = parse_go_rfc3339(&format!("{}T{:02}:00:00+00:00", date, hour))?;
        let dt = t.with_timezone(&Utc);
        let named = Local
            .offset_from_utc_datetime(&dt.naive_utc())
            .local_minus_utc()
            == 0;
        Ok(HourDt { dt, named })
    }

    /// `lib.DayStart(now).Add(time.Duration(hour) * time.Hour)` on a local
    /// `time.Now()` (Go's `DayStart` re-labels the local date as UTC).
    fn today(now: DateTime<Local>, hour: i64) -> Self {
        HourDt {
            dt: day_start(wall_as_utc(&now)) + chrono::Duration::hours(hour),
            named: true,
        }
    }

    fn add_hour(self) -> Self {
        HourDt {
            dt: self.dt + chrono::Duration::hours(1),
            named: self.named,
        }
    }

    /// Go `%v`/`%+v` (`Time.String()` without a monotonic reading).
    fn go_string(&self) -> String {
        let s = gofmt::time(self.dt);
        if self.named {
            s
        } else {
            s.replace(" +0000 UTC", " +0000 +0000")
        }
    }
}

impl std::fmt::Display for HourDt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.go_string())
    }
}

/// Go `getMemUsage`: the memory line printed around a forced GC. There is no
/// tracing GC here, so the resident set size stands in for every counter and
/// `#gc` is always 0 (documented deviation, diagnostics only).
fn get_mem_usage() -> String {
    let rss_mb = std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .nth(1)
                .and_then(|pages| pages.parse::<u64>().ok())
        })
        .map(|pages| (pages * 4096) >> 20)
        .unwrap_or(0);
    format!(
        "alloc:{0}M heap-alloc:{0}M(0k objs) total:{0}M sys:{0}M #gc:0",
        rss_mb
    )
}

/// Go `runGC`: memory line, `runtime.GC()`, memory line.
pub fn run_gc() {
    printf!("{}\n", get_mem_usage());
    printf!("{}\n", get_mem_usage());
}

/// Go `markAsProcessed`: remember that the hour was fetched (`gha_parsed`),
/// so that hours without events for the project are not fetched again.
fn mark_as_processed(con: &PgConn, ctx: &Ctx, dt: &HourDt) {
    if !ctx.db_out {
        return;
    }
    exec_sql_with_err(
        con,
        ctx,
        &insert_ignore(&format!("into gha_parsed(dt) values({})", n_value(1))),
        &[SqlArg::Time(dt.dt.fixed_offset())],
    );
}

/// Filters of one run: organisations/repositories as sets or regular
/// expressions (Go passes them separately to `getGHAJSON`).
struct Filters<'a> {
    forg: &'a BTreeSet<String>,
    frepo: &'a BTreeSet<String>,
    org_re: Option<&'a GoRegex>,
    repo_re: Option<&'a GoRegex>,
    maybe_hide: MaybeHide<'a>,
    skip_dates: &'a BTreeSet<String>,
}

/// Counters of one GH Archive line: events found/written and, for damaged
/// lines, broken chunks skipped and events recovered from the pieces.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct LineStats {
    found: i64,
    events: i64,
    broken: i64,
    recovered: i64,
}

/// One decoded event in either GH Archive format.
enum Decoded {
    New(Box<Event>),
    Old(Box<EventOld>),
}

/// Strict decode of one JSON value in the run's format (`GHA2DB_OLDFMT`).
fn decode_event(ctx: &Ctx, json: &[u8]) -> Result<Decoded, serde_json::Error> {
    if ctx.old_format {
        serde_json::from_slice::<EventOld>(json).map(|e| Decoded::Old(Box::new(e)))
    } else {
        serde_json::from_slice::<Event>(json).map(|e| Decoded::New(Box::new(e)))
    }
}

/// Go `parseJSON`: process one GH Archive line. A line that is a single
/// well-formed event is decoded directly; anything else (NUL padding, glued
/// events, garbage) is split by `recover_json_chunks` and every piece that
/// still decodes is processed while the broken ones are logged and skipped —
/// a damaged line never stops the run.
fn parse_json(
    con: &PgConn,
    ctx: &Ctx,
    idx: usize,
    njsons: usize,
    json: &[u8],
    dt: &HourDt,
    flt: &Filters<'_>,
) -> LineStats {
    let mut st = LineStats::default();
    if is_plain_line(json) {
        if let Ok(ev) = decode_event(ctx, json) {
            let (f, e) = process_event(con, ctx, json, &ev, dt, flt);
            st.found += f;
            st.events += e;
            return st;
        }
    }
    for chunk in recover_json_chunks(json) {
        let raw = chunk.bytes();
        // A broken chunk is never an event, even when the decoder takes it
        // (Go's jsoniter accepts invalid UTF-8 that Postgres rejects).
        match decode_event(ctx, raw) {
            Ok(ev) if matches!(chunk, JsonChunk::Json(_)) => {
                st.recovered += 1;
                let (f, e) = process_event(con, ctx, raw, &ev, dt, flt);
                st.found += f;
                st.events += e;
            }
            Ok(_) => {
                st.broken += 1;
                log_broken_json(ctx, idx, njsons, raw, dt, "broken JSON chunk", st.broken);
            }
            Err(err) => {
                st.broken += 1;
                log_broken_json(ctx, idx, njsons, raw, dt, &err.to_string(), st.broken);
            }
        }
    }
    st
}

/// Logs one undecodable chunk the way Go does: an `Error(<hour>)` line, the
/// chunk saved (best effort, only with `GHA2DB_JSON`) as
/// `jsons/error_<hour>-<line>-<lines>[-<n>].json` (`n` > 1 for further
/// chunks of the same line) and the `Cannot unmarshal` report on stdout and
/// stderr.
fn log_broken_json(
    ctx: &Ctx,
    idx: usize,
    njsons: usize,
    raw: &[u8],
    dt: &HourDt,
    err: &str,
    nth: i64,
) {
    let json_str = safe_utf8_bytes(raw);
    printf!("Error({}): {}\n", to_gha_date(dt.dt), err);
    if ctx.json_out {
        let mut ofn = format!("jsons/error_{}-{}-{}", to_gha_date(dt.dt), idx + 1, njsons);
        if nth > 1 {
            ofn = format!("{}-{}", ofn, nth);
        }
        ofn.push_str(".json");
        if let Err(e) = try_write_file_0644(&ofn, raw) {
            printf!("{}: cannot save broken JSON: {}\n", to_gha_date(dt.dt), e);
        }
    }
    printf!("{}: Cannot unmarshal:\n{}\n{}\n", dt, json_str, err);
    eprint!("{}: Cannot unmarshal:\n{}\n{}\n", dt, json_str, err);
}

/// The filtering/writing half of Go `parseJSON` for one decoded event:
/// `(found, events written)`.
fn process_event(
    con: &PgConn,
    ctx: &Ctx,
    json: &[u8],
    ev: &Decoded,
    dt: &HourDt,
    flt: &Filters<'_>,
) -> (i64, i64) {
    let (full_name, actor_name) = match ev {
        Decoded::Old(o) => (make_old_repo_name(&o.repository), o.actor.clone()),
        Decoded::New(n) => (n.repo.name.clone(), n.actor.login.clone()),
    };
    let mut f = 0;
    let mut e = 0;
    if repo_hit(
        ctx,
        &full_name,
        flt.forg,
        flt.frepo,
        flt.org_re,
        flt.repo_re,
    ) && actor_hit(ctx, &actor_name)
    {
        let eid = match ev {
            Decoded::Old(o) => hash_strings(&[
                &o.type_,
                &o.actor,
                &o.repository.name,
                &to_ymdhms_date(*o.created_at),
            ])
            .to_string(),
            Decoded::New(n) => n.id.clone(),
        };
        if ctx.json_out {
            // We want to Unmarshal/Marshall ALL JSON data, regardless of what is defined in lib.Event
            let pretty = pretty_print_json(json);
            let ofn = format!("jsons/{}_{}.json", dt.dt.timestamp(), eid);
            write_file_0644(&ofn, &pretty);
        }
        if ctx.db_out {
            e = match ev {
                Decoded::Old(o) => write_to_db_old_fmt(con, ctx, &eid, o, flt.maybe_hide),
                Decoded::New(n) => write_to_db(con, ctx, n, flt.maybe_hide),
            };
        }
        if ctx.debug >= 1 {
            printf!("Processed: '{}' event: {}\n", dt, eid);
        }
        f = 1;
    }
    (f, e)
}

/// Go `getGHAJSON`: the work for one hour of GH Archive data — download the
/// gzipped JSON lines (with retries), split and process them, and mark the
/// hour as parsed.
fn get_gha_json(ctx: &Ctx, dt: HourDt, flt: &Filters<'_>) {
    printf!("Working on {}\n", dt);

    // Connect to Postgres DB
    let con = pg_conn(ctx);

    // Check skip GHA date config
    if flt.skip_dates.contains(&to_ymdh_date(dt.dt)) {
        printf!("Skipped {}\n", dt);
        mark_as_processed(&con, ctx, &dt);
        con.close();
        return;
    }

    let gha_url = if ctx.gharchive_url.is_empty() {
        GHARCHIVE_URL
    } else {
        ctx.gharchive_url.as_str()
    };
    let fname = format!("{}{}.json.gz", gha_url, to_gha_date(dt.dt));

    // Get gzipped JSON array via HTTP
    let mut trials: i64 = 0;
    let jsons_bytes: Vec<u8>;
    loop {
        trials += 1;
        if trials > 1 {
            printf!("Retry({}) {}\n", trials, dt);
        }
        let timeout = Duration::from_secs(60 * (trials * ctx.http_timeout).max(0) as u64);
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(10)
            .timeout_global(Some(timeout))
            .build();
        let agent: ureq::Agent = config.into();
        let body = agent
            .get(&fname)
            .call()
            .map_err(|e| format!("Get {:?}: {}", fname, e))
            .and_then(|mut resp| {
                let mut body = Vec::new();
                match resp.body_mut().as_reader().read_to_end(&mut body) {
                    Ok(_) => Ok(body),
                    Err(e) => Err(format!("Get {:?}: {}", fname, e)),
                }
            });
        let body = match body {
            Ok(b) => b,
            Err(err) => {
                printf!("{}: Error http.Get:\n{}\n", dt, err);
                if trials < ctx.http_retry {
                    std::thread::sleep(Duration::from_secs((1 + rng::intn(20)) * trials as u64));
                    continue;
                }
                eprint!("{}: Error http.Get:\n{}\n", dt, err);
                fatal_on_error(err);
            }
        };

        // Decompress Gzipped response
        if let Some(err) = gz::header_error(&body) {
            printf!("{}: No data yet, gzip reader:\n{}\n", dt, err);
            if trials < ctx.http_retry {
                std::thread::sleep(Duration::from_secs((1 + rng::intn(3)) * trials as u64));
                continue;
            }
            eprint!("{}: No data yet, gzip reader:\n{}\n", dt, err);
            printf!("Gave up on {}\n", dt);
            con.close();
            return;
        }
        printf!("Opened {}\n", fname);

        match gz::read_all(&body) {
            Ok(b) => jsons_bytes = b,
            Err((partial, err)) => {
                printf!("{}: Error (no data yet, ioutil readall):\n{}\n", dt, err);
                if trials < ctx.http_retry {
                    std::thread::sleep(Duration::from_secs((1 + rng::intn(20)) * trials as u64));
                    continue;
                }
                eprint!("{}: Error (no data yet, ioutil readall):\n{}\n", dt, err);
                if partial.is_empty() {
                    printf!("Gave up on {}\n", dt);
                    con.close();
                    return;
                }
                // The archive keeps serving a truncated/corrupted hour: use
                // whatever decompressed instead of losing the whole hour.
                printf!(
                    "{}: Recovered {} bytes from broken archive after {} attempt(s), continuing\n",
                    dt,
                    partial.len(),
                    trials
                );
                jsons_bytes = partial;
            }
        }
        if trials > 1 {
            printf!("Recovered({}) & decompressed {}\n", trials, fname);
        } else {
            printf!("Decompressed {}\n", fname);
        }
        break;
    }

    // Split JSON array into separate JSONs
    let jsons_array: Vec<&[u8]> = jsons_bytes.split(|b| *b == b'\n').collect();
    printf!("Split {}, {} JSONs\n", fname, jsons_array.len());

    // Process JSONs one by one
    let (mut n, mut f, mut e) = (0i64, 0i64, 0i64);
    let (mut broken, mut recovered) = (0i64, 0i64);
    let njsons = jsons_array.len();
    for (i, json) in jsons_array.iter().enumerate() {
        if json.is_empty() {
            continue;
        }
        let st = parse_json(&con, ctx, i, njsons, json, &dt, flt);
        n += 1;
        f += st.found;
        e += st.events;
        broken += st.broken;
        recovered += st.recovered;
    }
    printf!(
        "Parsed: {}: {} JSONs, found {} matching, events {}\n",
        fname,
        n,
        f,
        e
    );
    if broken > 0 || recovered > 0 {
        printf!(
            "Recovered {}: {} broken JSON chunk(s) skipped, {} event(s) recovered\n",
            fname,
            broken,
            recovered
        );
    }
    // Mark date as computed, to skip fetching this JSON again when it contains no events for a current project
    mark_as_processed(&con, ctx, &dt);
    con.close();
}

// ---------------------------------------------------------------------------
// OpenDigger — the second event source.
//
// An OpenDigger hour file has the GH Archive format and holds the public GitHub
// events OpenDigger OBSERVED in that hour (GH Archive: the events created in its
// hour), far more of them than GH Archive delivers now. It is published about an
// hour after the hour ends, sometimes days later. After its GH Archive hours
// every run reads OpenDigger hours too and stores each event the database does
// not have yet: the result is the union of both archives. The hours processed
// are recorded in their own table, so a run continues where OpenDigger ingestion
// left off, whatever GH Archive hours it was asked for. Nothing here is fatal:
// an hour that is not published or cannot be read stays unrecorded and is
// requested again by a later run.
// ---------------------------------------------------------------------------

/// Go `odTable`: the OpenDigger hours processed (what `gha_parsed` is for GH Archive).
const OD_TABLE: &str = "gha_parsed_opendigger";

/// Go `odFlushEvents`: events of one OpenDigger hour kept in memory before they are stored.
const OD_FLUSH_EVENTS: usize = 5000;

/// Outcome of one OpenDigger hour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OdStatus {
    /// Read to its end and stored, the hour is recorded.
    Processed,
    /// Not published: HTTP 404.
    NotAvailable,
    /// Could not be read, the hour stays pending.
    NotFetched,
}

/// Why an attempt did not read the hour.
const OD_NOT_PUBLISHED: &str = "not published";
const OD_REQUEST_NOT_COMPLETED: &str = "request not completed";
const OD_BROKEN_STREAM: &str = "broken stream";
const OD_TIME_LIMIT: &str = "time limit reached";

/// Go `odStats`: counters of one OpenDigger hour (summed for the whole pass).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct OdStats {
    /// JSON lines read.
    jsons: i64,
    /// Events of the project's repositories and actors.
    found: i64,
    /// Events stored (new to the database).
    events: i64,
    /// Not stored: the same activity is already there as a restored event.
    restored: i64,
    /// Not stored: created too long before the hour of the file.
    old: i64,
    /// Damaged chunks skipped.
    broken: i64,
    /// Events recovered from damaged lines.
    recovered: i64,
}

impl OdStats {
    fn add(&mut self, o: &OdStats) {
        self.jsons += o.jsons;
        self.found += o.found;
        self.events += o.events;
        self.restored += o.restored;
        self.old += o.old;
        self.broken += o.broken;
        self.recovered += o.recovered;
    }
}

/// Go `odResult`: outcome of one OpenDigger hour; `eids`: the ids the stored
/// events have in the database.
#[derive(Clone, Debug)]
struct OdResult {
    status: OdStatus,
    st: OdStats,
    eids: Vec<i64>,
}

/// Go `odPostprocessScripts`: the targeted postprocess scripts
/// (`run_event_ids_postprocess` reads them).
const OD_POSTPROCESS_SCRIPTS: [&str; 3] = [
    "util_sql/postprocess_texts_ids.sql",
    "util_sql/postprocess_labels_ids.sql",
    "util_sql/postprocess_issues_prs_ids.sql",
];

/// One attempt at an OpenDigger hour that did not read it: the reason for the
/// log and, when there is one, the underlying error text (debug only).
struct OdAttempt {
    reason: String,
    detail: Option<String>,
}

/// An OpenDigger hour: always plain UTC (Go normalises them the same way).
fn od_hour(dt: DateTime<Utc>) -> HourDt {
    HourDt { dt, named: true }
}

/// Go `openDiggerFirstHour`: the first hour OpenDigger has.
fn opendigger_first_hour() -> DateTime<Utc> {
    fatal_on_err(DateTime::parse_from_rfc3339(OPENDIGGER_FIRST_HOUR)).with_timezone(&Utc)
}

/// Go `openDiggerHours`: the OpenDigger hours of one run, oldest first, and how
/// many of them precede the requested range. `from`, `to`: the requested hours
/// (inclusive); `first`: the first hour OpenDigger has; `marked`: the hours
/// already processed (the oldest one is where OpenDigger ingestion started on
/// this database); `lookback`: hours.
/// 1. catching up: the hours not processed yet between the place OpenDigger
///    ingestion left off and the requested range: every hour after the newest
///    processed one and the gaps below it that are at most `lookback` hours older
///    (an hour OpenDigger never publishes is given up after that), never before
///    the oldest processed hour;
/// 2. the requested range from the first OpenDigger hour on, processed before or
///    not, like GH Archive hours.
fn opendigger_hours(
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    first: DateTime<Utc>,
    marked: &[DateTime<Utc>],
    lookback: i64,
) -> (Vec<DateTime<Utc>>, usize) {
    let hour = chrono::Duration::hours(1);
    let start = from.max(first);
    let mut hours: Vec<DateTime<Utc>> = Vec::new();
    if to < start {
        return (hours, 0);
    }
    let mut n_before = 0;
    if let (Some(min_dt), Some(max_dt)) = (marked.iter().min(), marked.iter().max()) {
        let done: HashSet<i64> = marked.iter().map(|dt| dt.timestamp()).collect();
        let low = (*max_dt - chrono::Duration::hours(lookback))
            .max(*min_dt + hour)
            .max(first);
        let mut dt = low;
        while dt < start {
            if !done.contains(&dt.timestamp()) {
                hours.push(dt);
            }
            dt += hour;
        }
        n_before = hours.len();
    }
    let mut dt = start;
    while dt <= to {
        hours.push(dt);
        dt += hour;
    }
    (hours, n_before)
}

/// Go `markOpenDiggerProcessed`: record the OpenDigger hour as processed.
fn mark_opendigger_processed(con: &PgConn, ctx: &Ctx, dt: DateTime<Utc>) {
    exec_sql_with_err(
        con,
        ctx,
        &insert_ignore(&format!("into {}(dt) values({})", OD_TABLE, n_value(1))),
        &[SqlArg::Time(dt.fixed_offset())],
    );
}

/// Go `openDiggerPlan`: the hours of this run (see [`opendigger_hours`]). Creates
/// the table of processed hours when it is missing and, on the first run on a
/// database, records the hour before this run's first OpenDigger hour as the
/// place where OpenDigger ingestion starts: later runs catch up from there even
/// when none of this run's hours is published. `None`: OpenDigger cannot be used
/// in this run.
fn opendigger_plan(
    con: &PgConn,
    ctx: &Ctx,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    first: DateTime<Utc>,
) -> Option<(Vec<DateTime<Utc>>, usize)> {
    if !table_exists(con, ctx, OD_TABLE) {
        let created = exec_sql(
            con,
            ctx,
            &format!(
                "create table if not exists {}(dt timestamp not null, primary key(dt))",
                OD_TABLE
            ),
            &[],
        );
        if let Err(err) = created {
            if !table_exists(con, ctx, OD_TABLE) {
                printf!(
                    "OpenDigger: table {} cannot be created, OpenDigger is not used in this run: {}\n",
                    OD_TABLE,
                    err
                );
                return None;
            }
        }
    }
    let mut rows = query_sql_with_err(
        con,
        ctx,
        &format!("select dt from {} order by dt", OD_TABLE),
        &[],
    );
    let mut marked: Vec<DateTime<Utc>> = Vec::new();
    while rows.next() {
        let mut dt = DateTime::<Utc>::UNIX_EPOCH;
        fatal_on_pg_err(rows.scan(&mut [&mut dt]));
        marked.push(dt);
    }
    fatal_on_pg_err(rows.err());
    fatal_on_pg_err(rows.close());
    if marked.is_empty() {
        let baseline = from.max(first) - chrono::Duration::hours(1);
        mark_opendigger_processed(con, ctx, baseline);
        marked.push(baseline);
    }
    Some(opendigger_hours(
        from,
        to,
        first,
        &marked,
        OPENDIGGER_LOOKBACK_HOURS,
    ))
}

/// Go `restoredTwin`: is the activity of this native event already stored as a
/// restored event — the artificial event of a ghapi2db restore pass
/// ([`artificial_twin_id`]) or, for a push, a push restored by get_repos that
/// holds its head commit. OpenDigger delivers an event an hour to days after it
/// happened, the restore passes may have been faster.
fn restored_twin(con: &PgConn, ctx: &Ctx, h: &Event) -> bool {
    let pl = &h.payload;
    let object_id: i64 = match h.type_.as_str() {
        "PushEvent" => {
            let head = match pl.head.as_deref() {
                Some(head) if !head.is_empty() => head,
                _ => return false,
            };
            let mut rows = query_sql_with_err(
                con,
                ctx,
                &format!(
                    "select 1 from gha_commits where sha = {} and event_id < 0 limit 1",
                    n_value(1)
                ),
                &[SqlArg::from(head)],
            );
            let found = rows.next();
            fatal_on_pg_err(rows.err());
            fatal_on_pg_err(rows.close());
            return found;
        }
        "IssueCommentEvent" | "PullRequestReviewCommentEvent" | "CommitCommentEvent" => {
            pl.comment.as_ref().map_or(0, |c| c.id)
        }
        "PullRequestReviewEvent" => pl.review.as_ref().map_or(0, |r| r.id),
        "ForkEvent" => pl.forkee.as_ref().map_or(0, |f| f.id),
        "ReleaseEvent" => pl.release.as_ref().map_or(0, |r| r.id),
        "IssuesEvent" => pl.issue.as_ref().map_or(0, |i| i.id),
        "PullRequestEvent" => pl.pull_request.as_ref().map_or(0, |p| p.id),
        _ => return false,
    };
    let action = pl.action.as_deref().unwrap_or("");
    let Some((twin_id, timed)) = artificial_twin_id(&h.type_, action, object_id) else {
        return false;
    };
    let mut rows = query_sql_with_err(
        con,
        ctx,
        &format!(
            "select created_at from gha_events where id = {}",
            n_value(1)
        ),
        &[SqlArg::from(twin_id)],
    );
    let mut created_at: Option<DateTime<Utc>> = None;
    while rows.next() {
        let mut dt = DateTime::<Utc>::UNIX_EPOCH;
        fatal_on_pg_err(rows.scan(&mut [&mut dt]));
        created_at = Some(dt);
    }
    fatal_on_pg_err(rows.err());
    fatal_on_pg_err(rows.close());
    match created_at {
        None => false,
        Some(created_at) => !timed || artificial_twin_time_match(*h.created_at, created_at),
    }
}

/// Go `keepOpenDiggerEvent`: the filtering half for one decoded OpenDigger event —
/// an event of the project's repositories and actors is kept for writing unless
/// it was created too long before the hour of its file.
fn keep_opendigger_event(
    ctx: &Ctx,
    h: Box<Event>,
    dt: &HourDt,
    flt: &Filters<'_>,
    kept: &mut Vec<Event>,
    st: &mut OdStats,
) {
    if !repo_hit(
        ctx,
        &h.repo.name,
        flt.forg,
        flt.frepo,
        flt.org_re,
        flt.repo_re,
    ) || !actor_hit(ctx, &h.actor.login)
    {
        return;
    }
    st.found += 1;
    if *h.created_at < dt.dt - chrono::Duration::hours(OPENDIGGER_MAX_AGE_HOURS) {
        st.old += 1;
        if ctx.debug >= 1 {
            printf!(
                "OpenDigger: '{}' event: {} created {}: too old, not stored\n",
                dt,
                h.id,
                to_ymdhms_date(*h.created_at)
            );
        }
        return;
    }
    kept.push(*h);
}

/// Go `parseOpenDiggerJSON`: one OpenDigger line — like [`parse_json`], but the
/// project's events are kept, not written.
fn parse_opendigger_json(
    ctx: &Ctx,
    idx: usize,
    json: &[u8],
    dt: &HourDt,
    flt: &Filters<'_>,
    kept: &mut Vec<Event>,
    st: &mut OdStats,
) {
    if is_plain_line(json) {
        if let Ok(Decoded::New(ev)) = decode_event(ctx, json) {
            keep_opendigger_event(ctx, ev, dt, flt, kept, st);
            return;
        }
    }
    let mut broken = 0i64;
    for chunk in recover_json_chunks(json) {
        let raw = chunk.bytes();
        match decode_event(ctx, raw) {
            Ok(Decoded::New(ev)) if matches!(chunk, JsonChunk::Json(_)) => {
                st.recovered += 1;
                keep_opendigger_event(ctx, ev, dt, flt, kept, st);
            }
            Ok(_) => {
                broken += 1;
                st.broken += 1;
                log_broken_json(ctx, idx, 0, raw, dt, "broken JSON chunk", broken);
            }
            Err(err) => {
                broken += 1;
                st.broken += 1;
                log_broken_json(ctx, idx, 0, raw, dt, &err.to_string(), broken);
            }
        }
    }
}

/// Go `odEventLocks`: one event is written by one thread at a time — the writer
/// checks that an event id does not exist and then inserts it, so two OpenDigger
/// hours read in parallel must not write the same event at once (real files do
/// not repeat an event; the run must not stop if they ever do).
static OD_EVENT_LOCKS: [Mutex<()>; 64] = [const { Mutex::new(()) }; 64];

/// Go `odEventLock`: the lock of an event id.
fn od_event_lock(id: &str) -> &'static Mutex<()> {
    let n = id.parse::<u64>().unwrap_or(0);
    &OD_EVENT_LOCKS[(n % OD_EVENT_LOCKS.len() as u64) as usize]
}

/// Go `writeOpenDiggerEvents`: store the kept events of an OpenDigger hour, in the
/// order of the file — an event whose activity is already stored as a restored
/// event is skipped ([`restored_twin`]), an event id the database already has
/// (GH Archive, the events feed, an earlier run) is skipped by the writer. The
/// ids of the events stored are added to `eids` (the stored id, see
/// [`native_event_id`]).
fn write_opendigger_events(
    con: &PgConn,
    ctx: &Ctx,
    events: &[Event],
    dt: &HourDt,
    flt: &Filters<'_>,
    st: &mut OdStats,
    eids: &mut Vec<i64>,
) {
    for h in events {
        if restored_twin(con, ctx, h) {
            st.restored += 1;
            if ctx.debug >= 1 {
                printf!(
                    "OpenDigger: '{}' event: {}: already restored, not stored\n",
                    dt,
                    h.id
                );
            }
            continue;
        }
        let written = {
            let _lock = od_event_lock(&h.id)
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            write_to_db(con, ctx, h, flt.maybe_hide)
        };
        if written > 0 {
            st.events += 1;
            if let Ok(id) = h.id.parse::<i64>() {
                eids.push(native_event_id(id, &h.type_, *h.created_at));
            }
        }
        if ctx.debug >= 1 {
            printf!("Processed: '{}' event: {}\n", dt, h.id);
        }
    }
}

/// Go `openDiggerPostprocess`: the derived tables (texts, labels, issue to pull
/// request links) of the events the pass stored. OpenDigger delivers events late
/// and the regular postprocess of the structure tool links only issues and pull
/// requests with ids above the ones it linked before, so the stored events get
/// the targeted postprocess, like the events the ghapi2db events feed stores.
/// Not fatal: without the scripts the pass only says so.
fn opendigger_postprocess(ctx: &Ctx, eids: &mut [i64]) {
    if eids.is_empty() {
        return;
    }
    let data_prefix = if ctx.local {
        "./".to_string()
    } else {
        ctx.data_dir.clone()
    };
    for script in OD_POSTPROCESS_SCRIPTS {
        if devstatscode::io::read_file(ctx, &format!("{}{}", data_prefix, script)).is_err() {
            printf!(
                "OpenDigger: targeted postprocess not run for {} event(s): {} is not available\n",
                eids.len(),
                script
            );
            return;
        }
    }
    eids.sort_unstable();
    run_event_ids_postprocess(ctx, eids);
}

/// Go `openDiggerLimits`: the time limits of an attempt at an OpenDigger hour —
/// the answer has to start within the GH Archive limit of that attempt, the whole
/// file gets [`OPENDIGGER_TIMEOUT_FACTOR`] times as long (it is hundreds of MB).
/// Zero: no limit, like Go's `http.Client.Timeout`.
fn opendigger_limits(ctx: &Ctx, trial: i64) -> (Duration, Duration) {
    let start = Duration::from_secs(60 * (trial * ctx.http_timeout).max(0) as u64);
    (start, start * OPENDIGGER_TIMEOUT_FACTOR as u32)
}

/// Go `notRead` (in `fetchOpenDiggerHour`): why the stream ended early — the time
/// limit or the stream itself.
fn od_not_read(err: &std::io::Error) -> &'static str {
    let timed_out = err.kind() == std::io::ErrorKind::TimedOut
        || err
            .get_ref()
            .and_then(|e| e.downcast_ref::<ureq::Error>())
            .is_some_and(|e| matches!(e, ureq::Error::Timeout(_)));
    if timed_out {
        OD_TIME_LIMIT
    } else {
        OD_BROKEN_STREAM
    }
}

/// Go `fetchOpenDiggerHour`: one attempt at an OpenDigger hour — the file is read
/// as a stream (it is hundreds of MB, GBs decompressed), only the project's
/// events are kept and they are stored (`store`, Go: `writeOpenDiggerEvents`)
/// when the stream ended cleanly (earlier only when [`OD_FLUSH_EVENTS`] of them
/// are waiting). `start`, `whole`: the time limits ([`opendigger_limits`]) for
/// the start of the answer and for the whole file. `Ok`: processed; `Err`: not
/// published ([`OD_NOT_PUBLISHED`]) or why the attempt did not make it.
fn fetch_opendigger_hour(
    ctx: &Ctx,
    fname: &str,
    start: Duration,
    whole: Duration,
    dt: &HourDt,
    flt: &Filters<'_>,
    store: &mut dyn FnMut(&[Event], &mut OdStats),
) -> Result<OdStats, OdAttempt> {
    let attempt = |reason: &str, detail: Option<String>| OdAttempt {
        reason: reason.to_string(),
        detail,
    };
    let limit = |d: Duration| (!d.is_zero()).then_some(d);
    let config = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .max_redirects(10)
        .timeout_global(limit(whole))
        .timeout_resolve(limit(start))
        .timeout_connect(limit(start))
        .timeout_recv_response(limit(start))
        .build();
    let agent: ureq::Agent = config.into();
    let mut resp = match agent.get(fname).call() {
        Ok(resp) => resp,
        Err(err) => {
            return Err(attempt(
                OD_REQUEST_NOT_COMPLETED,
                Some(format!("Get {:?}: {}", fname, err)),
            ))
        }
    };
    let status = resp.status().as_u16();
    if status == 404 {
        return Err(attempt(OD_NOT_PUBLISHED, None));
    }
    if status != 200 {
        return Err(attempt(&format!("HTTP status {}", status), None));
    }
    let mut st = OdStats::default();
    // Go's gzip reader fails on a body without a gzip header (`EOF` for an empty one)
    let mut body = BufReader::new(resp.body_mut().as_reader());
    match body.fill_buf() {
        Ok([]) => return Err(attempt(OD_BROKEN_STREAM, Some("EOF".to_string()))),
        Ok(_) => {}
        Err(err) => return Err(attempt(od_not_read(&err), Some(err.to_string()))),
    }
    let mut reader = BufReader::with_capacity(1 << 20, flate2::bufread::MultiGzDecoder::new(body));
    let mut kept: Vec<Event> = Vec::new();
    let mut buf: Vec<u8> = Vec::new();
    let mut idx = 0usize;
    loop {
        buf.clear();
        let n = match reader.read_until(b'\n', &mut buf) {
            Ok(n) => n,
            // what was kept is not stored: the next attempt (or run) reads the hour again
            Err(err) => return Err(attempt(od_not_read(&err), Some(err.to_string()))),
        };
        if n == 0 {
            break;
        }
        let line = buf.strip_suffix(b"\n").unwrap_or(&buf);
        if !line.is_empty() {
            parse_opendigger_json(ctx, idx, line, dt, flt, &mut kept, &mut st);
            st.jsons += 1;
            if kept.len() >= OD_FLUSH_EVENTS {
                store(&kept, &mut st);
                kept.clear();
            }
        }
        idx += 1;
    }
    store(&kept, &mut st);
    Ok(st)
}

/// Go `getOpenDiggerJSON`: one OpenDigger hour, the work of a single thread like
/// [`get_gha_json`] — fetch it (with the GH Archive retry settings), store the
/// project's events the database lacks and record the hour. An hour that is not
/// published or cannot be read is not recorded and never stops the run.
fn get_opendigger_json(ctx: &Ctx, dt: DateTime<Utc>, flt: &Filters<'_>) -> OdResult {
    let mut status = OdStatus::NotFetched;
    let mut stats = OdStats::default();
    // what an attempt stored before it broke stays stored: its ids count too
    let mut eids: Vec<i64> = Vec::new();

    // Connect to Postgres DB
    let con = pg_conn(ctx);

    let od_url = if ctx.opendigger_url.is_empty() {
        OPENDIGGER_URL
    } else {
        ctx.opendigger_url.as_str()
    };
    let fname = format!("{}{}.json.gz", od_url, to_gha_date(dt));
    let hour = od_hour(dt);
    let mut store = |events: &[Event], st: &mut OdStats| {
        write_opendigger_events(&con, ctx, events, &hour, flt, st, &mut eids)
    };
    let mut trial: i64 = 0;
    loop {
        trial += 1;
        let (start, whole) = opendigger_limits(ctx, trial);
        match fetch_opendigger_hour(ctx, &fname, start, whole, &hour, flt, &mut store) {
            Ok(st) => {
                mark_opendigger_processed(&con, ctx, dt);
                printf!(
                    "OpenDigger parsed: {}: {} JSONs, found {} matching, events {}, already restored {}, too old {}\n",
                    fname,
                    st.jsons,
                    st.found,
                    st.events,
                    st.restored,
                    st.old
                );
                if st.broken > 0 || st.recovered > 0 {
                    printf!(
                        "Recovered {}: {} broken JSON chunk(s) skipped, {} event(s) recovered\n",
                        fname,
                        st.broken,
                        st.recovered
                    );
                }
                status = OdStatus::Processed;
                stats = st;
                break;
            }
            Err(att) if att.reason == OD_NOT_PUBLISHED => {
                if ctx.debug > 0 {
                    printf!("OpenDigger: {}: {}\n", fname, att.reason);
                }
                status = OdStatus::NotAvailable;
                break;
            }
            Err(att) => {
                printf!(
                    "OpenDigger: {}: attempt {} of {}: {}\n",
                    fname,
                    trial,
                    ctx.http_retry,
                    att.reason
                );
                if ctx.debug > 0 {
                    if let Some(detail) = att.detail {
                        printf!("OpenDigger: {}: attempt {}: {}\n", fname, trial, detail);
                    }
                }
                if trial >= ctx.http_retry {
                    printf!(
                        "OpenDigger: {}: not fetched, the hour stays pending\n",
                        fname
                    );
                    break;
                }
                std::thread::sleep(Duration::from_secs((1 + rng::intn(20)) * trial as u64));
            }
        }
    }
    con.close();
    OdResult {
        status,
        st: stats,
        eids,
    }
}

/// Go `openDigger`: the OpenDigger pass of a run, after its GH Archive hours —
/// the hours to check ([`opendigger_plan`]), one thread per hour like the GH
/// Archive loop, and the summary.
fn opendigger(ctx: &Ctx, d_from: DateTime<Utc>, d_to: DateTime<Utc>, flt: &Filters<'_>) {
    let con = pg_conn(ctx);
    let plan = opendigger_plan(&con, ctx, d_from, d_to, opendigger_first_hour());
    con.close();
    let Some((hours, n_before)) = plan else {
        return;
    };
    let (Some(first), Some(last)) = (hours.first(), hours.last()) else {
        return;
    };
    printf!(
        "OpenDigger: {} hour(s) to check: {} - {}, {} before the requested range\n",
        hours.len(),
        to_ymdh_date(*first),
        to_ymdh_date(*last),
        n_before
    );
    let mut total = OdStats::default();
    let (mut processed, mut not_available, mut not_fetched) = (0usize, 0usize, 0usize);
    let mut eids: Vec<i64> = Vec::new();
    let mut collect = |res: OdResult| {
        match res.status {
            OdStatus::Processed => processed += 1,
            OdStatus::NotAvailable => not_available += 1,
            OdStatus::NotFetched => not_fetched += 1,
        }
        total.add(&res.st);
        eids.extend(res.eids);
    };
    let mut thr_n = get_threads_num(&mut ctx.copy_context());
    if thr_n > 1 {
        let (tx, rx) = mpsc::channel::<OdResult>();
        let mut n_threads = 0usize;
        let mut prc = 0usize;
        std::thread::scope(|scope| {
            for dt in hours.iter().copied() {
                let tx = tx.clone();
                scope.spawn(move || {
                    let _ = tx.send(get_opendigger_json(ctx, dt, flt));
                });
                n_threads += 1;
                while n_threads >= thr_n {
                    collect(rx.recv().expect("worker sends its result"));
                    n_threads -= 1;
                    prc += 1;
                    if prc.is_multiple_of(10) {
                        thr_n = get_threads_num(&mut ctx.copy_context());
                    }
                }
            }
            while n_threads > 0 {
                collect(rx.recv().expect("worker sends its result"));
                n_threads -= 1;
            }
        });
    } else {
        for dt in hours.iter().copied() {
            collect(get_opendigger_json(ctx, dt, flt));
        }
    }
    printf!(
        "OpenDigger: {} hour(s) processed, {} not available, {} not fetched; {} JSONs, found {} matching, events {}, already restored {}, too old {}\n",
        processed,
        not_available,
        not_fetched,
        total.jsons,
        total.found,
        total.events,
        total.restored,
        total.old
    );
    opendigger_postprocess(ctx, &mut eids);
}

/// Go `strconv.Atoi(hour)` (fatal on error) or the current local hour for
/// the `now` keyword.
fn parse_hour(arg: &str, now: DateTime<Local>) -> i64 {
    if arg.to_lowercase() == NOW {
        now.hour() as i64
    } else {
        fatal_on_err(devstatscode::time::parse_go_int(arg))
    }
}

/// Go `gha2db`: main work horse.
fn gha2db(args: &[String]) {
    // Current date
    let now = Local::now();
    let started = Instant::now();
    // Init stuff (Go also tunes the GC here — `debug.SetGCPercent(25)`)
    let mut ctx = Ctx::default();
    ctx.init();
    signal::setup_timeout_signal(&ctx);

    let dctx = ctx.clone();
    let _deferred = if ctx.refresh_commit_roles {
        defer(move || roles::refresh_commit_roles(&dctx))
    } else {
        defer(move || roles::update_commit_roles(&dctx))
    };

    let (start_d, start_h, end_d, end_h) = (&args[0], &args[1], &args[2], &args[3]);

    // Parse from day & hour
    let hour_from = parse_hour(start_h, now);
    let d_from = if start_d.to_lowercase() == TODAY {
        HourDt::today(now, hour_from)
    } else {
        fatal_on_err(HourDt::parse(start_d, hour_from))
    };

    // Parse to day & hour (re-evaluated after every processed hour, so a
    // `today now` end moves along with the wall clock)
    let mut curr_now = now;
    let mut d_to = d_from;
    let date_to_func = |d_to: &mut HourDt, curr_now: &mut DateTime<Local>| {
        *curr_now = Local::now();
        let hour_to = parse_hour(end_h, *curr_now);
        *d_to = if end_d.to_lowercase() == TODAY {
            HourDt::today(*curr_now, hour_to)
        } else {
            fatal_on_err(HourDt::parse(end_d, hour_to))
        };
    };
    date_to_func(&mut d_to, &mut curr_now);

    // Stripping whitespace from org and repo params
    let strip = |x: &str| x.trim().to_string();
    let mut org: BTreeSet<String> = BTreeSet::new();
    let mut org_re: Option<GoRegex> = None;
    if args.len() >= 5 {
        if let Some(re) = args[4].strip_prefix("regexp:") {
            org_re = Some(GoRegex::must(re));
        } else {
            org = strings_map_to_set(strip, args[4].split(',').map(str::to_string).collect());
        }
    }
    let mut repo: BTreeSet<String> = BTreeSet::new();
    let mut repo_re: Option<GoRegex> = None;
    if args.len() >= 6 {
        if let Some(re) = args[5].strip_prefix("regexp:") {
            repo_re = Some(GoRegex::must(re));
        } else {
            repo = strings_map_to_set(strip, args[5].split(',').map(str::to_string).collect());
        }
    }

    // Get number of CPUs available
    let mut thr_n = get_threads_num(&mut ctx);
    printf!(
        "gha2db.go: Running ({} CPUs): {} - {} {} {}\n",
        thr_n,
        d_from,
        d_to,
        strings_set_keys(&org).join("+"),
        strings_set_keys(&repo).join("+")
    );

    // GDPR data hiding
    let sha_map = get_hidden(&ctx, HIDE_CFG_FILE);

    // Skipping JSON dates
    let data_prefix = if ctx.local {
        "./".to_string()
    } else {
        ctx.data_dir.clone()
    };

    // Read GHA dates to skip
    let data = fatal_on_err(devstatscode::io::read_file(
        &ctx,
        &format!("{}{}", data_prefix, ctx.skip_dates_yaml),
    ));

    // Read list and convert it to set
    let skip_dates_list: SkipDatesList = fatal_on_err(yamlv2::de::unmarshal(&data));
    let skip_dates: BTreeSet<String> = skip_dates_list
        .dates
        .iter()
        .map(|date| to_ymdh_date(*date))
        .collect();

    // SHA-256 git repositories have 64 character commit ids: a database created with varchar(40)
    // commit id columns gets them widened before anything is written
    if ctx.db_out {
        let con = pg_conn(&ctx);
        widen_commit_id_columns(&con, &ctx);
        con.close();
    }

    let hider = maybe_hide_func(sha_map);
    let flt = Filters {
        forg: &org,
        frepo: &repo,
        org_re: org_re.as_ref(),
        repo_re: repo_re.as_ref(),
        maybe_hide: &hider,
        skip_dates: &skip_dates,
    };
    let flt = &flt;

    let mut igc = 0usize;
    let mut maybe_gc = || {
        igc += 1;
        if igc.is_multiple_of(24) {
            run_gc();
        }
    };

    let mut dt = d_from;
    let mut prc = 0usize;
    let ctx_ref = &ctx;
    if thr_n > 1 {
        let (tx, rx) = mpsc::channel::<HourDt>();
        let mut mp: HashMap<HourDt, ()> = HashMap::new();
        let mut n_threads = 0usize;
        std::thread::scope(|scope| {
            while dt <= d_to {
                date_to_func(&mut d_to, &mut curr_now);
                let tx = tx.clone();
                scope.spawn(move || {
                    get_gha_json(ctx_ref, dt, flt);
                    let _ = tx.send(dt);
                });
                mp.insert(dt, ());
                dt = dt.add_hour();
                n_threads += 1;
                while n_threads >= thr_n {
                    let prcdt = rx.recv().expect("worker sends its hour");
                    mp.remove(&prcdt);
                    n_threads -= 1;
                    date_to_func(&mut d_to, &mut curr_now);
                    maybe_gc();
                    prc += 1;
                    if prc.is_multiple_of(10) {
                        thr_n = get_threads_num(&mut ctx_ref.copy_context());
                    }
                }
            }
            printf!("Final threads join (processed {})\n", prc);
            while n_threads > 0 {
                if ctx_ref.debug >= 0 {
                    // Go iterates the map (random order); sorted here.
                    let mut dta: Vec<String> = mp.keys().map(|k| to_ymdh_date(k.dt)).collect();
                    dta.sort();
                    printf!("{} remain: {}\n", n_threads, dta.join(", "));
                }
                let prcdt = rx.recv().expect("worker sends its hour");
                mp.remove(&prcdt);
                n_threads -= 1;
                date_to_func(&mut d_to, &mut curr_now);
                maybe_gc();
            }
        });
    } else {
        printf!("Using single threaded version\n");
        while dt <= d_to {
            date_to_func(&mut d_to, &mut curr_now);
            get_gha_json(ctx_ref, dt, flt);
            dt = dt.add_hour();
            maybe_gc();
        }
    }
    // OpenDigger hours: the second event source, the database gets the union of both archives (see `opendigger`)
    if !ctx.skip_opendigger && ctx.db_out && !ctx.old_format {
        date_to_func(&mut d_to, &mut curr_now);
        if d_to.dt >= opendigger_first_hour() {
            opendigger(ctx_ref, d_from.dt, d_to.dt, flt);
            curr_now = Local::now();
        }
    }
    // Finished (Go: `currNow.Sub(now)` — the last `dateToFunc` reading)
    let elapsed = (curr_now - now).to_std().unwrap_or_default();
    let _ = started;
    printf!("All done: {}\n", format_go_duration(elapsed));
}

fn main() {
    exit_on_panic();
    gofmt::mark_process_start();
    let dt_start = Instant::now();
    let args: Vec<String> = std::env::args().collect();
    // Required args
    if args.len() < 5 {
        printf!(
            "Arguments required: date_from_YYYY-MM-DD hour_from_HH date_to_YYYY-MM-DD hour_to_HH \
             ['org1,org2,...,orgN' ['repo1,repo2,...,repoN']]\n"
        );
        std::process::exit(1);
    }
    gha2db(&args[1..]);
    printf!("Time: {}\n", format_go_duration(dt_start.elapsed()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Datelike;

    #[test]
    fn hour_dt_rendering() {
        let h = HourDt::parse("2015-01-01", 15).unwrap();
        assert_eq!(to_gha_date(h.dt), "2015-01-01-15");
        let utc = HourDt { named: true, ..h };
        assert_eq!(utc.go_string(), "2015-01-01 15:00:00 +0000 UTC");
        let nameless = HourDt { named: false, ..h };
        assert_eq!(nameless.go_string(), "2015-01-01 15:00:00 +0000 +0000");
        assert_eq!(utc.add_hour().go_string(), "2015-01-01 16:00:00 +0000 UTC");
        assert_eq!(
            HourDt::parse("2015-13-01", 0).unwrap_err(),
            "parsing time \"2015-13-01T00:00:00+00:00\": month out of range"
        );
        assert_eq!(
            HourDt::parse("2015-01-01", 24).unwrap_err(),
            "parsing time \"2015-01-01T24:00:00+00:00\": hour out of range"
        );
        assert_eq!(
            HourDt::parse("2015-02-30", 1).unwrap_err(),
            "parsing time \"2015-02-30T01:00:00+00:00\": day out of range"
        );
        assert_eq!(
            HourDt::parse("2015-01-01", 100).unwrap_err(),
            "parsing time \"2015-01-01T100:00:00+00:00\" as \"2006-01-02T15:04:05Z07:00\": cannot parse \"0:00:00+00:00\" as \":\""
        );
        assert_eq!(
            HourDt::parse("2015-01-01", -5).unwrap_err(),
            "parsing time \"2015-01-01T-5:00:00+00:00\" as \"2006-01-02T15:04:05Z07:00\": cannot parse \"-5:00:00+00:00\" as \"15\""
        );
    }

    #[test]
    fn today_uses_local_wall_clock_relabelled_as_utc() {
        let now = Local.with_ymd_and_hms(2024, 5, 6, 7, 8, 9).unwrap();
        let h = HourDt::today(now, 3);
        assert_eq!(h.go_string(), "2024-05-06 03:00:00 +0000 UTC");
        assert_eq!(h.dt.year(), 2024);
    }

    #[test]
    fn log_broken_json_saves_only_with_json_out_best_effort() {
        // Relative `jsons/` paths: run in a scratch working directory
        // (nothing else in this binary depends on the cwd).
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let dir = tempfile::tempdir().unwrap();
        std::env::set_current_dir(dir.path()).unwrap();
        let dt = HourDt::parse("2015-01-01", 15).unwrap();
        let chunk: &[u8] = b"{\"id\":\"1\",\"repo\":{\"name\":\"a/b\xff\"}}";
        let mut ctx = Ctx::default();

        // Without GHA2DB_JSON nothing is saved (no jsons/ directory is needed).
        log_broken_json(&ctx, 48, 144, chunk, &dt, "broken JSON chunk", 1);
        assert!(!dir.path().join("jsons").exists());

        // With GHA2DB_JSON the chunk is saved as is, further chunks of the
        // same line get a -n suffix.
        ctx.json_out = true;
        std::fs::create_dir(dir.path().join("jsons")).unwrap();
        log_broken_json(&ctx, 48, 144, chunk, &dt, "broken JSON chunk", 1);
        log_broken_json(&ctx, 48, 144, b"garbage", &dt, "broken JSON chunk", 2);
        assert_eq!(
            std::fs::read(dir.path().join("jsons/error_2015-01-01-15-49-144.json")).unwrap(),
            chunk
        );
        assert_eq!(
            std::fs::read(dir.path().join("jsons/error_2015-01-01-15-49-144-2.json")).unwrap(),
            b"garbage"
        );
        assert_eq!(
            std::fs::read_dir(dir.path().join("jsons")).unwrap().count(),
            2
        );

        // Saving is best effort: a missing jsons/ directory never panics or exits.
        std::fs::remove_dir_all(dir.path().join("jsons")).unwrap();
        log_broken_json(&ctx, 0, 4, b"x", &dt, "broken JSON chunk", 1);
        assert!(!dir.path().join("jsons").exists());
    }
    fn ymdh(s: &str) -> DateTime<Utc> {
        chrono::NaiveDateTime::parse_from_str(&format!("{s}:00:00"), "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
    }

    #[test]
    fn opendigger_first_hour_and_constants() {
        assert_eq!(
            opendigger_first_hour(),
            Utc.with_ymd_and_hms(2026, 9, 6, 0, 0, 0).unwrap()
        );
        assert_eq!(OPENDIGGER_URL, "https://gharchive.open-digger.net/");
        assert_eq!(OPENDIGGER_MAX_AGE_HOURS, 168);
        assert_eq!(OPENDIGGER_LOOKBACK_HOURS, 168);
        assert_eq!(
            od_hour(ymdh("2026-12-03 12")).go_string(),
            "2026-12-03 12:00:00 +0000 UTC"
        );
    }

    /// The OpenDigger hours of one run: catching up from where OpenDigger ingestion
    /// left off, then the requested range (the cases of Go `TestOpenDiggerHours`).
    #[test]
    fn opendigger_hours_of_a_run() {
        let first = opendigger_first_hour();
        let span = |a: &str, b: &str| -> Vec<String> {
            let mut out = Vec::new();
            let mut dt = ymdh(a);
            while dt <= ymdh(b) {
                out.push(dt.format("%Y-%m-%d %H").to_string());
                dt += chrono::Duration::hours(1);
            }
            out
        };
        let list = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
        let join = |parts: Vec<Vec<String>>| -> Vec<String> { parts.concat() };
        // (name, from, to, marked, lookback, hours, hours before the requested range)
        type Case = (
            &'static str,
            &'static str,
            &'static str,
            Vec<&'static str>,
            i64,
            Vec<String>,
            usize,
        );
        let cases: Vec<Case> = vec![
            (
                "range before the first hour",
                "2026-01-01 00",
                "2026-09-05 23",
                vec![],
                168,
                vec![],
                0,
            ),
            (
                "range ends at the first hour",
                "2026-09-05 20",
                "2026-09-06 00",
                vec![],
                168,
                list(&["2026-09-06 00"]),
                0,
            ),
            (
                "range crosses the first hour",
                "2026-09-05 22",
                "2026-09-06 02",
                vec![],
                168,
                span("2026-09-06 00", "2026-09-06 02"),
                0,
            ),
            (
                "range after the first hour, nothing processed",
                "2026-12-03 10",
                "2026-12-03 12",
                vec![],
                168,
                span("2026-12-03 10", "2026-12-03 12"),
                0,
            ),
            (
                "only the starting point recorded: nothing to catch up",
                "2026-12-03 10",
                "2026-12-03 12",
                vec!["2026-12-03 09"],
                168,
                span("2026-12-03 10", "2026-12-03 12"),
                0,
            ),
            (
                "starting point before the era",
                "2026-01-01 00",
                "2026-09-06 01",
                vec!["2026-09-05 23"],
                168,
                span("2026-09-06 00", "2026-09-06 01"),
                0,
            ),
            (
                "the next run catches up the hours that were not published",
                "2026-12-03 13",
                "2026-12-03 14",
                vec!["2026-12-03 09", "2026-12-03 10"],
                168,
                span("2026-12-03 11", "2026-12-03 14"),
                2,
            ),
            (
                "everything after the newest processed hour, however old",
                "2026-12-03 13",
                "2026-12-03 13",
                vec!["2026-10-01 00", "2026-10-01 01"],
                168,
                span("2026-10-01 02", "2026-12-03 13"),
                span("2026-10-01 02", "2026-12-03 12").len(),
            ),
            (
                "a gap below the newest processed hour is checked again",
                "2026-12-03 13",
                "2026-12-03 13",
                vec![
                    "2026-12-01 00",
                    "2026-12-03 09",
                    "2026-12-03 11",
                    "2026-12-03 12",
                ],
                168,
                join(vec![
                    span("2026-12-01 01", "2026-12-03 08"),
                    list(&["2026-12-03 10", "2026-12-03 13"]),
                ]),
                span("2026-12-01 01", "2026-12-03 08").len() + 1,
            ),
            (
                "a gap older than the lookback is given up",
                "2026-12-03 13",
                "2026-12-03 13",
                vec!["2026-11-01 00", "2026-11-01 02", "2026-12-03 12"],
                2,
                list(&["2026-12-03 10", "2026-12-03 11", "2026-12-03 13"]),
                2,
            ),
            (
                "lookback boundary is inclusive",
                "2026-12-03 13",
                "2026-12-03 13",
                vec!["2026-12-01 00", "2026-12-03 12"],
                3,
                list(&[
                    "2026-12-03 09",
                    "2026-12-03 10",
                    "2026-12-03 11",
                    "2026-12-03 13",
                ]),
                3,
            ),
            (
                "nothing before the oldest processed hour",
                "2026-12-03 13",
                "2026-12-03 13",
                vec!["2026-12-03 10", "2026-12-03 12"],
                168,
                list(&["2026-12-03 11", "2026-12-03 13"]),
                1,
            ),
            (
                "never before the first OpenDigger hour",
                "2026-09-06 03",
                "2026-09-06 03",
                vec!["2026-09-01 00", "2026-09-06 01"],
                168,
                list(&["2026-09-06 00", "2026-09-06 02", "2026-09-06 03"]),
                2,
            ),
            (
                "processed hours of the requested range are read again",
                "2026-12-03 10",
                "2026-12-03 12",
                vec![
                    "2026-12-03 09",
                    "2026-12-03 10",
                    "2026-12-03 11",
                    "2026-12-03 12",
                ],
                168,
                span("2026-12-03 10", "2026-12-03 12"),
                0,
            ),
            (
                "an older range does not catch up",
                "2026-10-01 00",
                "2026-10-01 01",
                vec!["2026-12-03 09", "2026-12-03 12"],
                168,
                span("2026-10-01 00", "2026-10-01 01"),
                0,
            ),
            (
                "an older range partly processed: only gaps below it inside the lookback",
                "2026-12-03 05",
                "2026-12-03 06",
                vec!["2026-12-03 01", "2026-12-03 03", "2026-12-03 12"],
                168,
                list(&[
                    "2026-12-03 02",
                    "2026-12-03 04",
                    "2026-12-03 05",
                    "2026-12-03 06",
                ]),
                2,
            ),
            (
                "end before start",
                "2026-12-03 12",
                "2026-12-03 10",
                vec!["2026-12-03 01"],
                168,
                vec![],
                0,
            ),
        ];
        for (i, (name, from, to, marked, lookback, want, want_before)) in cases.iter().enumerate() {
            let marked: Vec<DateTime<Utc>> = marked.iter().map(|m| ymdh(m)).collect();
            let (hours, n_before) =
                opendigger_hours(ymdh(from), ymdh(to), first, &marked, *lookback);
            let got: Vec<String> = hours
                .iter()
                .map(|dt| dt.format("%Y-%m-%d %H").to_string())
                .collect();
            assert_eq!(
                (&got, n_before),
                (want, *want_before),
                "case {} ({name})",
                i + 1
            );
        }
    }

    /// A GH Archive format event line.
    fn od_event(id: &str, e_type: &str, repo: &str, actor: &str, created_at: &str) -> String {
        format!(
            r#"{{"id":"{id}","type":"{e_type}","actor":{{"id":1,"login":"{actor}"}},"repo":{{"id":2,"name":"{repo}"}},"payload":{{}},"public":true,"created_at":"{created_at}"}}"#
        )
    }

    /// The filter half of the OpenDigger pass: repositories, actors and the age
    /// guard (the cases of Go `TestKeepOpenDiggerEvent`).
    #[test]
    fn keep_opendigger_event_filters_and_age_guard() {
        let ctx = Ctx::default();
        let dt = od_hour(ymdh("2026-12-03 12"));
        let forg: BTreeSet<String> = ["org".to_string()].into_iter().collect();
        let frepo: BTreeSet<String> = BTreeSet::new();
        let skip_dates: BTreeSet<String> = BTreeSet::new();
        let hider = |s: &str| s.to_string();
        let flt = Filters {
            forg: &forg,
            frepo: &frepo,
            org_re: None,
            repo_re: None,
            maybe_hide: &hider,
            skip_dates: &skip_dates,
        };
        let ev = |repo: &str, created_at: &str| -> Box<Event> {
            Box::new(
                serde_json::from_str(&od_event("1", "WatchEvent", repo, "a", created_at)).unwrap(),
            )
        };
        // (name, repository, created_at, found, old, kept)
        let cases: [(&str, &str, &str, i64, i64, usize); 8] = [
            (
                "another repository",
                "other/repo",
                "2026-12-03T12:00:00Z",
                0,
                0,
                0,
            ),
            ("no repository name", "", "2026-12-03T12:00:00Z", 0, 0, 0),
            (
                "created in the hour",
                "org/repo",
                "2026-12-03T12:30:00Z",
                1,
                0,
                1,
            ),
            (
                "created 53 hours earlier (a late push)",
                "org/repo",
                "2026-12-01T07:00:00Z",
                1,
                0,
                1,
            ),
            (
                "created exactly 168 hours earlier",
                "org/repo",
                "2026-11-26T12:00:00Z",
                1,
                0,
                1,
            ),
            (
                "created 168 hours and a second earlier",
                "org/repo",
                "2026-11-26T11:59:59Z",
                1,
                1,
                0,
            ),
            (
                "created months earlier",
                "org/repo",
                "2026-06-02T10:00:00Z",
                1,
                1,
                0,
            ),
            (
                "created after the hour",
                "org/repo",
                "2026-12-03T14:00:00Z",
                1,
                0,
                1,
            ),
        ];
        for (i, (name, repo, created_at, found, old, kept_n)) in cases.iter().enumerate() {
            let mut st = OdStats::default();
            let mut kept: Vec<Event> = Vec::new();
            keep_opendigger_event(&ctx, ev(repo, created_at), &dt, &flt, &mut kept, &mut st);
            assert_eq!(
                (st.found, st.old, kept.len()),
                (*found, *old, *kept_n),
                "case {} ({name})",
                i + 1
            );
        }
        // no creation time (Go's zero time)
        let mut st = OdStats::default();
        let mut kept: Vec<Event> = Vec::new();
        let no_time: Box<Event> = Box::new(
            serde_json::from_str(r#"{"id":"1","type":"WatchEvent","actor":{"id":1,"login":"a"},"repo":{"id":2,"name":"org/repo"},"payload":{}}"#).unwrap(),
        );
        keep_opendigger_event(&ctx, no_time, &dt, &flt, &mut kept, &mut st);
        assert_eq!((st.found, st.old, kept.len()), (1, 1, 0));
        // the actors filter applies like on the GH Archive path
        let fctx = Ctx {
            actors_filter: true,
            actors_forbid: Some(GoRegex::must("^a$")),
            ..Ctx::default()
        };
        let mut st = OdStats::default();
        let mut kept: Vec<Event> = Vec::new();
        keep_opendigger_event(
            &fctx,
            ev("org/repo", "2026-12-03T12:00:00Z"),
            &dt,
            &flt,
            &mut kept,
            &mut st,
        );
        assert_eq!((st.found, kept.len()), (0, 0));
    }

    /// One attempt at an OpenDigger hour against a local server (the cases of Go
    /// `TestFetchOpenDiggerHour`): nothing is stored because no event is kept.
    #[test]
    fn fetch_opendigger_hour_outcomes() {
        use devstats_compat::gharchive::{gzip, Archive, FakeGHArchive};
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let dt = od_hour(ymdh("2026-12-03 12"));
        let other = od_event("1", "WatchEvent", "other/repo", "a", "2026-12-03T12:00:01Z");
        let old = od_event(
            "2",
            "PullRequestEvent",
            "org/repo",
            "a",
            "2026-06-02T10:00:00Z",
        );
        let good = gzip(format!("{other}\n{old}\n\n{other}\n{old}").as_bytes());
        let mut two_members = gzip(format!("{other}\n").as_bytes());
        two_members.extend(gzip(format!("{old}\n").as_bytes()));
        let srv = FakeGHArchive::start();
        srv.hour("2026-12-03-12", vec![Archive::gz(good.clone())]);
        srv.hour(
            "2026-12-03-13",
            vec![Archive::raw(404, "text/plain", "not found")],
        );
        srv.hour(
            "2026-12-03-14",
            vec![Archive::raw(503, "text/plain", "unavailable")],
        );
        srv.hour(
            "2026-12-03-15",
            vec![Archive::gz(good[..good.len() - 12].to_vec())],
        );
        srv.hour(
            "2026-12-03-16",
            vec![Archive::raw(200, "application/gzip", "this is not gzip")],
        );
        srv.hour("2026-12-03-17", vec![Archive::gz(gzip(b""))]);
        srv.hour(
            "2026-12-03-18",
            vec![Archive::gz(gzip(
                format!("{other}\n{{\"id\":\"3\"\n{other}\n").as_bytes(),
            ))],
        );
        srv.hour(
            "2026-12-03-19",
            vec![Archive::raw(403, "text/plain", "forbidden")],
        );
        srv.hour("2026-12-03-20", vec![Archive::gz(two_members)]);
        srv.hour("2026-12-03-21", vec![Archive::empty()]);
        srv.hour("2026-12-03-22", vec![Archive::hangup()]);
        let ctx = Ctx {
            http_timeout: 1,
            ..Ctx::default()
        };
        let (start, whole) = opendigger_limits(&ctx, 1);
        let forg: BTreeSet<String> = ["org".to_string()].into_iter().collect();
        let frepo: BTreeSet<String> = BTreeSet::new();
        let skip_dates: BTreeSet<String> = BTreeSet::new();
        let hider = |s: &str| s.to_string();
        let flt = Filters {
            forg: &forg,
            frepo: &frepo,
            org_re: None,
            repo_re: None,
            maybe_hide: &hider,
            skip_dates: &skip_dates,
        };
        let st = |jsons: i64, found: i64, old: i64, broken: i64| OdStats {
            jsons,
            found,
            old,
            broken,
            ..OdStats::default()
        };
        // (name, hour, reason ("" = processed), has an error detail, counters)
        let cases: [(&str, &str, &str, bool, OdStats); 11] = [
            (
                "processed: empty lines are not counted, the last line needs no line end",
                "2026-12-03-12",
                "",
                false,
                st(4, 2, 2, 0),
            ),
            (
                "not published",
                "2026-12-03-13",
                OD_NOT_PUBLISHED,
                false,
                st(0, 0, 0, 0),
            ),
            (
                "server problem",
                "2026-12-03-14",
                "HTTP status 503",
                false,
                st(0, 0, 0, 0),
            ),
            (
                "truncated file",
                "2026-12-03-15",
                OD_BROKEN_STREAM,
                true,
                st(0, 0, 0, 0),
            ),
            (
                "not a gzip file",
                "2026-12-03-16",
                OD_BROKEN_STREAM,
                true,
                st(0, 0, 0, 0),
            ),
            ("empty file", "2026-12-03-17", "", false, st(0, 0, 0, 0)),
            ("damaged line", "2026-12-03-18", "", false, st(3, 0, 0, 1)),
            (
                "forbidden is not 'not published'",
                "2026-12-03-19",
                "HTTP status 403",
                false,
                st(0, 0, 0, 0),
            ),
            (
                "two gzip members",
                "2026-12-03-20",
                "",
                false,
                st(2, 1, 1, 0),
            ),
            (
                "no body at all",
                "2026-12-03-21",
                OD_BROKEN_STREAM,
                true,
                st(0, 0, 0, 0),
            ),
            (
                "connection dropped",
                "2026-12-03-22",
                OD_REQUEST_NOT_COMPLETED,
                true,
                st(0, 0, 0, 0),
            ),
        ];
        for (i, (name, hour, reason, has_detail, want)) in cases.iter().enumerate() {
            let fname = format!("{}{}.json.gz", srv.base_url(), hour);
            let mut stored = 0usize;
            let mut store = |events: &[Event], _: &mut OdStats| stored += events.len();
            match fetch_opendigger_hour(&ctx, &fname, start, whole, &dt, &flt, &mut store) {
                Ok(got) => {
                    assert_eq!(*reason, "", "case {} ({name}): processed", i + 1);
                    assert_eq!(got, *want, "case {} ({name})", i + 1);
                }
                Err(att) => {
                    assert_eq!(att.reason, *reason, "case {} ({name})", i + 1);
                    assert_eq!(
                        att.detail.is_some(),
                        *has_detail,
                        "case {} ({name}): {:?}",
                        i + 1,
                        att.detail
                    );
                }
            }
            assert_eq!(stored, 0, "case {} ({name})", i + 1);
        }
        // a server that does not answer at all
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let mut store = |_: &[Event], _: &mut OdStats| {};
        let res = fetch_opendigger_hour(
            &ctx,
            &format!("http://127.0.0.1:{port}/2026-12-03-12.json.gz"),
            start,
            whole,
            &dt,
            &flt,
            &mut store,
        );
        let att = res.expect_err("no server");
        assert_eq!(att.reason, OD_REQUEST_NOT_COMPLETED);
        assert!(att.detail.is_some());
        // the events of the project are handed over for storing, in file order
        let ok1 = od_event("11", "WatchEvent", "org/repo", "a", "2026-12-03T12:00:01Z");
        let ok2 = od_event("12", "ForkEvent", "org/other", "b", "2026-12-03T11:00:01Z");
        srv.hour(
            "2026-12-03-23",
            vec![Archive::gz(gzip(
                format!("{ok1}\n{other}\n{old}\n{ok2}\n").as_bytes(),
            ))],
        );
        let mut ids: Vec<String> = Vec::new();
        let mut calls = 0usize;
        let mut store = |events: &[Event], st: &mut OdStats| {
            calls += 1;
            ids.extend(events.iter().map(|e| e.id.clone()));
            st.events += events.len() as i64;
        };
        let got = fetch_opendigger_hour(
            &ctx,
            &format!("{}2026-12-03-23.json.gz", srv.base_url()),
            start,
            whole,
            &dt,
            &flt,
            &mut store,
        )
        .ok()
        .expect("processed");
        assert_eq!(
            got,
            OdStats {
                jsons: 4,
                found: 3,
                events: 2,
                old: 1,
                ..OdStats::default()
            }
        );
        assert_eq!((ids, calls), (vec!["11".to_string(), "12".to_string()], 1));
        // earlier whenever OD_FLUSH_EVENTS of them are waiting
        let n = OD_FLUSH_EVENTS + 1;
        let mut many = String::new();
        for i in 0..n {
            many.push_str(&od_event(
                &(100_000 + i).to_string(),
                "WatchEvent",
                "org/repo",
                "a",
                "2026-12-03T12:00:01Z",
            ));
            many.push('\n');
            if i % 1000 == 0 {
                many.push_str(&other);
                many.push('\n');
            }
        }
        srv.hour("2026-12-04-0", vec![Archive::gz(gzip(many.as_bytes()))]);
        let mut ids: Vec<String> = Vec::new();
        let mut calls: Vec<usize> = Vec::new();
        let mut store = |events: &[Event], st: &mut OdStats| {
            calls.push(events.len());
            ids.extend(events.iter().map(|e| e.id.clone()));
            st.events += events.len() as i64;
        };
        let got = fetch_opendigger_hour(
            &ctx,
            &format!("{}2026-12-04-0.json.gz", srv.base_url()),
            start,
            whole,
            &dt,
            &flt,
            &mut store,
        )
        .ok()
        .expect("processed");
        assert_eq!(
            got,
            OdStats {
                jsons: n as i64 + 6,
                found: n as i64,
                events: n as i64,
                ..OdStats::default()
            }
        );
        assert_eq!(calls, vec![OD_FLUSH_EVENTS, 1]);
        assert_eq!(ids.len(), n);
        assert_eq!(ids[0], "100000");
        assert_eq!(ids[n - 1], (100_000 + n - 1).to_string());
    }

    /// The lock of an event id (Go `TestOdEventLock`): the same id always gets the
    /// same lock, ids that follow each other get different ones.
    #[test]
    fn od_event_lock_by_id() {
        assert!(std::ptr::eq(
            od_event_lock("22231094188"),
            od_event_lock("22231094188")
        ));
        let seen: HashSet<*const Mutex<()>> = (0..OD_EVENT_LOCKS.len() as u64)
            .map(|i| od_event_lock(&(22_231_094_188 + i).to_string()) as *const Mutex<()>)
            .collect();
        assert_eq!(seen.len(), OD_EVENT_LOCKS.len());
        // an id that is not a number still gets a lock
        for id in ["", "abc", "-5"] {
            assert!(
                std::ptr::eq(od_event_lock(id), &OD_EVENT_LOCKS[0]),
                "{id:?}"
            );
        }
    }

    /// The time limits of an attempt (the cases of Go `TestOpenDiggerLimits`): the
    /// GH Archive one for the start of the answer, [`OPENDIGGER_TIMEOUT_FACTOR`]
    /// times as long for the whole file, none without a GH Archive limit.
    #[test]
    fn opendigger_limits_of_an_attempt() {
        let min = |m: u64| Duration::from_secs(60 * m);
        // (GHA2DB_HTTP_TIMEOUT, attempt, start, whole)
        let cases: [(i64, i64, Duration, Duration); 8] = [
            (3, 1, min(3), min(15)),
            (3, 2, min(6), min(30)),
            (3, 5, min(15), min(75)),
            (1, 1, min(1), min(5)),
            (2, 3, min(6), min(30)),
            (0, 1, Duration::ZERO, Duration::ZERO),
            (0, 4, Duration::ZERO, Duration::ZERO),
            (-1, 2, Duration::ZERO, Duration::ZERO),
        ];
        for (i, (timeout, trial, start, whole)) in cases.iter().enumerate() {
            let ctx = Ctx {
                http_timeout: *timeout,
                ..Ctx::default()
            };
            assert_eq!(
                opendigger_limits(&ctx, *trial),
                (*start, *whole),
                "case {}",
                i + 1
            );
        }
    }

    /// The start of the answer and the whole file have their own time limits (the
    /// cases of Go `TestFetchOpenDiggerHourTimeLimits`): a file that takes longer
    /// than the first one is read to its end, the limits end an answer that does
    /// not start and a file that does not finish.
    #[test]
    fn fetch_opendigger_hour_time_limits() {
        use devstats_compat::gharchive::{gzip, Slow, SlowArchive};
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let dt = od_hour(ymdh("2026-12-03 12"));
        let ok1 = od_event("11", "WatchEvent", "org/repo", "a", "2026-12-03T12:00:01Z");
        let ok2 = od_event("12", "ForkEvent", "org/other", "b", "2026-12-03T11:00:01Z");
        let body = gzip(format!("{ok1}\n{ok2}\n").as_bytes());
        let half = body.len() / 2;
        let pause = Duration::from_millis(1200);
        let minute = Duration::from_secs(60);
        let srv = SlowArchive::start();
        srv.hour(
            "fast",
            Slow::split(body.clone(), body.len(), Duration::ZERO),
        );
        // the answer starts at once, its second half follows after the pause
        srv.hour("slow", Slow::split(body.clone(), half, pause));
        srv.hour("stalled", Slow::split(body.clone(), half, minute));
        srv.hour("headers", Slow::split(body.clone(), 0, minute));
        srv.hour("silent", Slow::silent(body.clone(), minute));
        let ctx = Ctx::default();
        let forg: BTreeSet<String> = ["org".to_string()].into_iter().collect();
        let frepo: BTreeSet<String> = BTreeSet::new();
        let skip_dates: BTreeSet<String> = BTreeSet::new();
        let hider = |s: &str| s.to_string();
        let flt = Filters {
            forg: &forg,
            frepo: &frepo,
            org_re: None,
            repo_re: None,
            maybe_hide: &hider,
            skip_dates: &skip_dates,
        };
        let start = Duration::from_millis(500);
        let half_minute = Duration::from_secs(30);
        // (name, file, start, whole, reason ("" = processed), stored, shortest, longest)
        type Case<'a> = (
            &'a str,
            &'a str,
            Duration,
            Duration,
            &'a str,
            usize,
            Duration,
            Duration,
        );
        let cases: [Case; 5] = [
            (
                "a file slower than the limit for the start of the answer is read",
                "slow",
                start,
                minute,
                "",
                2,
                pause,
                minute,
            ),
            (
                "no limits",
                "fast",
                Duration::ZERO,
                Duration::ZERO,
                "",
                2,
                Duration::ZERO,
                minute,
            ),
            (
                "the file does not finish in time",
                "stalled",
                start,
                3 * start,
                OD_TIME_LIMIT,
                0,
                3 * start,
                half_minute,
            ),
            (
                "nothing follows the headers",
                "headers",
                start,
                3 * start,
                OD_TIME_LIMIT,
                0,
                3 * start,
                half_minute,
            ),
            (
                "the answer does not start in time",
                "silent",
                start,
                minute,
                OD_REQUEST_NOT_COMPLETED,
                0,
                start,
                half_minute,
            ),
        ];
        for (i, (name, file, start, whole, reason, want_stored, min, max)) in
            cases.iter().enumerate()
        {
            let fname = format!("{}{}.json.gz", srv.base_url(), file);
            let mut stored = 0usize;
            let mut store = |events: &[Event], _: &mut OdStats| stored += events.len();
            let began = Instant::now();
            let res = fetch_opendigger_hour(&ctx, &fname, *start, *whole, &dt, &flt, &mut store);
            let took = began.elapsed();
            match res {
                Ok(_) => assert_eq!(*reason, "", "case {} ({name}): processed", i + 1),
                Err(att) => {
                    assert_eq!(att.reason, *reason, "case {} ({name})", i + 1);
                    assert!(att.detail.is_some(), "case {} ({name})", i + 1);
                }
            }
            assert_eq!(stored, *want_stored, "case {} ({name})", i + 1);
            assert!(
                took >= *min && took <= *max,
                "case {} ({name}): took {took:?}, expected {min:?} - {max:?}",
                i + 1
            );
        }
    }

    /// An hour that is not published or cannot be read is reported, never fatal,
    /// and needs no database (Go `TestGetOpenDiggerJSONWithoutData`; the lines it
    /// prints are compared by the Go⇄Rust cases).
    #[test]
    fn get_opendigger_json_without_data() {
        use devstats_compat::gharchive::{Archive, FakeGHArchive};
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let srv = FakeGHArchive::start();
        srv.hour(
            "2026-12-03-13",
            vec![Archive::raw(404, "text/plain", "not found")],
        );
        srv.hour(
            "2026-12-03-14",
            vec![Archive::raw(502, "text/plain", "bad gateway")],
        );
        // the waits between attempts are random (1-20 s): one attempt is enough here
        let ctx = Ctx {
            opendigger_url: srv.base_url().to_string(),
            http_timeout: 1,
            http_retry: 1,
            ..Ctx::default()
        };
        let forg: BTreeSet<String> = BTreeSet::new();
        let frepo: BTreeSet<String> = BTreeSet::new();
        let skip_dates: BTreeSet<String> = BTreeSet::new();
        let hider = |s: &str| s.to_string();
        let flt = Filters {
            forg: &forg,
            frepo: &frepo,
            org_re: None,
            repo_re: None,
            maybe_hide: &hider,
            skip_dates: &skip_dates,
        };
        // (name, hour, outcome)
        let cases = [
            ("not published", "2026-12-03 13", OdStatus::NotAvailable),
            ("server problem", "2026-12-03 14", OdStatus::NotFetched),
        ];
        for (name, hour, status) in cases {
            srv.clear_requests();
            let res = get_opendigger_json(&ctx, ymdh(hour), &flt);
            assert_eq!(res.status, status, "{name}");
            assert_eq!(res.st, OdStats::default(), "{name}");
            assert!(res.eids.is_empty(), "{name}");
            assert_eq!(srv.requests().len(), 1, "{name}: one request");
        }
    }

    /// Without the targeted postprocess scripts the pass only says so (it never
    /// gets to the database); nothing to do without stored events (Go
    /// `TestOpenDiggerPostprocessWithoutScripts`).
    #[test]
    fn opendigger_postprocess_without_scripts() {
        std::env::set_var("GHA2DB_SKIPLOG", "1");
        let dir = tempfile::tempdir().unwrap();
        let ctx = Ctx {
            data_dir: format!("{}/", dir.path().display()),
            ..Ctx::default()
        };
        // no events: nothing is looked for
        opendigger_postprocess(&ctx, &mut []);
        // no scripts: returns before any database work (there is no database here)
        opendigger_postprocess(&ctx, &mut [1_000_000_000_003, 1_000_000_000_001]);
        // one of the three scripts is not enough either
        std::fs::create_dir(dir.path().join("util_sql")).unwrap();
        std::fs::write(
            dir.path().join("util_sql/postprocess_texts_ids.sql"),
            "select 1",
        )
        .unwrap();
        opendigger_postprocess(&ctx, &mut [5]);
        assert_eq!(
            OD_POSTPROCESS_SCRIPTS,
            [
                "util_sql/postprocess_texts_ids.sql",
                "util_sql/postprocess_labels_ids.sql",
                "util_sql/postprocess_issues_prs_ids.sql"
            ]
        );
    }
}
