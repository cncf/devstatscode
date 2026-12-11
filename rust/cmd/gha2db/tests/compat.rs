//! Go ⇄ Rust compatibility tests for `gha2db`.
//!
//! Every case runs each binary against its own scratch database
//! (`dbtest_gha2db_<case>_<go|rs>`, the full DevStats schema plus the
//! case's seed rows), its own scripted fake GH Archive
//! (`devstats_compat::gharchive::FakeGHArchive`, reached through
//! `GHA2DB_GHARCHIVE_URL`) and its own working directory (`jsons/`,
//! `skip_dates.yaml`, optionally `hide/hide.csv`). Compared per run: the
//! exit code, stdout (as lines, with the archive URL, the binary path, the
//! database names, durations, GC statistics, the `N remain:` lists and
//! now-derived dates masked; in order for single-threaded cases, as a sorted
//! multiset otherwise), the `Error: '…'` stderr lines; afterwards every table
//! of the database(s), the sorted log of the archive requests each binary
//! made and (when asked) the files left in `jsons/`.
//!
//! The archive hours are pseudonymised real GH Archive samples
//! (`rust/compat/fixtures/gha2db/*.json.gz`, see `gen_fixtures.py` there):
//! two pre-2015 (old format) hours, three new-format hours, one hour with
//! JSONs the tools cannot decode and the (real) empty 2012-03-10-15 hour.
//!
//! OpenDigger (the second event source) is switched off for every case
//! (`GHA2DB_SKIP_OPENDIGGER`) except the ones that script OpenDigger hours
//! (`Case::od_hour` / `Case::od`): those get a second fake archive, reached
//! through `GHA2DB_OPENDIGGER_URL`, and its request log is compared too.
//! The time limits case points both binaries at one slow server
//! (`devstats_compat::gharchive::SlowArchive`) instead.
//!
//! The tests need a PostgreSQL server (`test.sh` finds one; skipped
//! otherwise).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use devstats_compat::gharchive::{gzip, gzip_lines, Archive, FakeGHArchive, Slow, SlowArchive};
use devstats_compat::pg::{self as cpg, TestDb, NARROW_COMMIT_IDS, WIDENED_COMMIT_IDS};
use devstats_compat::{fixture, go_binary, is_go_duration, run, rust_binary, Invocation, Outcome};
use devstatscode::hash::hash_strings;
use regex::Regex;
use tempfile::TempDir;

fn go_bin() -> Option<PathBuf> {
    go_binary("gha2db")
}

fn rust_bin() -> PathBuf {
    rust_binary(env!("CARGO_BIN_EXE_gha2db"))
}

/// `Invocation` borrows its environment; the handful of strings per case are
/// simply leaked for the life of the test process.
fn leak(s: &str) -> &'static str {
    Box::leak(s.to_string().into_boxed_str())
}

/// Fixture hours (`rust/compat/fixtures/gha2db/<key>.json.gz`).
const H2013: &str = "2013-06-01-10";
const H2014: &str = "2014-12-31-23";
const H2015: &str = "2015-01-01-15";
const H2020: &str = "2020-05-01-10";
const H2025: &str = "2025-11-20-12";
/// Three events whose `created_at` is not RFC3339 — every JSON fails to decode.
const H_BROKEN: &str = "2012-03-11-12";
/// The real empty hour (a 20-byte gzip of nothing).
const H_EMPTY: &str = "2012-03-10-15";

/// SHA-1s of the strings anonymised by the `hide/hide.csv` cases.
const RULLZER_SHA1: &str = "16f2d52edcaec44656b79b18c493fd900b9ac5db";
const BABOLIVIER_SHA1: &str = "cb305dd4a7ad43570b69f6347676311ce690e33c";
const USER126_EMAIL_SHA1: &str = "5d35ebb5f44f7491040b3950b2e9fc95b0d9e408";
const ROELAND_NAME_SHA1: &str = "5d82dafddc14fd1c98a1739e7e648ea3133127da";

fn fixture_hour(key: &str) -> Archive {
    Archive::gz(fs::read(fixture(&format!("gha2db/{key}.json.gz"))).unwrap())
}

fn fixture_lines(key: &str) -> Vec<String> {
    let mut gz = flate2::read::MultiGzDecoder::new(
        fs::File::open(fixture(&format!("gha2db/{key}.json.gz"))).unwrap(),
    );
    let mut s = String::new();
    std::io::Read::read_to_string(&mut gz, &mut s).unwrap();
    s.lines()
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect()
}

/// The 2025 hour re-stamped after every native id band epoch (see
/// `devstatscode::eventid`): the events' `created_at` moved from
/// `2025-11-20T12:` to `2030-01-01T00:` (payload objects keep their dates).
const H2030: &str = "2030-01-01-0";

fn future_lines() -> Vec<String> {
    fixture_lines(H2025)
        .into_iter()
        .map(|l| {
            l.replace(
                "\"created_at\":\"2025-11-20T12:",
                "\"created_at\":\"2030-01-01T00:",
            )
        })
        .collect()
}

/// Actor rows resolving the `Signed-off-by:` trailers of the nextcloud
/// commits of the 2020 hour: by email, by `gha_actors_names`, by
/// `gha_actors.name`; the remaining trailers stay unresolved.
const ROLES_SEED: &str = "
insert into gha_actors(id, login, name) values (1001, 'rullzer', 'Roeland Jago Douma');
insert into gha_actors_emails(actor_id, email) values (1001, 'user126@example.com');
insert into gha_actors(id, login, name) values (1002, 'mario', 'Mario D');
insert into gha_actors_names(actor_id, name) values (1002, 'Mario Danic');
insert into gha_actors(id, login, name) values (1003, 'nickvergessen', 'Joas Schilling');
";

// ---------------------------------------------------------------------------
// Masks
// ---------------------------------------------------------------------------

/// `All done: 1.234s`, `Time: 1.234s` — Go `time.Duration`s after a marker.
static DURATION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(All done: |Time: )(-?[0-9][0-9.hmsµn]*)$").unwrap());
/// `3 remain: 2020-05-01 10, 2020-05-01 11` — the remaining hours of the
/// final join (Go map order, and in MT mode the set depends on timing).
static REMAIN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(\d+) remain: .*$").unwrap());
/// A `time.Now()`-derived date/hour/time stamp (the fixtures end in 2025).
static NOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"20(?:2[6-9]|[3-9]\d)-\d{2}-\d{2}(?:-\d{1,2}|T\d{2}| \d{2}:\d{2}:\d{2}(?:\.\d+)?(?: [+-]\d{4} \S+)?)?",
    )
    .unwrap()
});
/// A timestamp cell of a dump (`2026-09-12 01:02:03.123456`).
static TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\d{4})-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?([+-]\d{2}(:\d{2})?)?$").unwrap()
});

// ---------------------------------------------------------------------------
// Case / Side
// ---------------------------------------------------------------------------

struct Case {
    name: &'static str,
    /// Command line arguments of every run (one run per entry).
    runs: Vec<Vec<String>>,
    env: Vec<(&'static str, &'static str)>,
    seed: Vec<String>,
    /// SQL executed on the database just before a run (run index, SQL).
    before_run: Vec<(usize, String)>,
    affs: bool,
    affs_seed: Vec<String>,
    hours: Vec<(String, Vec<Archive>)>,
    /// Use OpenDigger (no `GHA2DB_SKIP_OPENDIGGER`).
    od: bool,
    /// Scripted OpenDigger hours (`YYYY-MM-DD-H`), any other hour is not published (404).
    od_hours: Vec<(String, Vec<Archive>)>,
    /// Extra files of the working directory (relative path, content).
    files: Vec<(String, Vec<u8>)>,
    skip_dates: Option<String>,
    jsons_dir: bool,
    st: bool,
    ordered: bool,
    loose: Vec<String>,
    compare_stdout: bool,
    compare_data: bool,
    compare_errors: bool,
    compare_jsons: bool,
    tz: &'static str,
}

impl Case {
    fn new(name: &'static str) -> Self {
        Case {
            name,
            runs: Vec::new(),
            env: Vec::new(),
            seed: Vec::new(),
            before_run: Vec::new(),
            affs: false,
            affs_seed: Vec::new(),
            hours: Vec::new(),
            od: false,
            od_hours: Vec::new(),
            files: Vec::new(),
            skip_dates: Some("skip_dates: []\n".to_string()),
            jsons_dir: true,
            st: true,
            ordered: true,
            loose: Vec::new(),
            compare_stdout: true,
            compare_data: true,
            compare_errors: true,
            compare_jsons: false,
            tz: "UTC",
        }
    }

    /// Add a run with these arguments.
    fn args(mut self, args: &[&str]) -> Self {
        self.runs.push(args.iter().map(|a| a.to_string()).collect());
        self
    }

    fn env(mut self, k: &'static str, v: &'static str) -> Self {
        self.env.push((k, v));
        self
    }

    fn seed(mut self, sql: &str) -> Self {
        self.seed.push(sql.to_string());
        self
    }

    /// Execute `sql` on the database just before run `run` (0 = the first run).
    fn before_run(mut self, run: usize, sql: &str) -> Self {
        self.before_run.push((run, sql.to_string()));
        self
    }

    /// Use a second (shared affiliations) database (`GHA2DB_AFFILIATIONS_DB`).
    fn affs(mut self) -> Self {
        self.affs = true;
        self
    }

    fn affs_seed(mut self, sql: &str) -> Self {
        self.affs_seed.push(sql.to_string());
        self
    }

    /// Script the answers of an archive hour (`YYYY-MM-DD-H`).
    fn hour(mut self, key: &str, answers: Vec<Archive>) -> Self {
        self.hours.push((key.to_string(), answers));
        self
    }

    /// Use OpenDigger: its hours that are not scripted are not published.
    fn od(mut self) -> Self {
        self.od = true;
        self
    }

    /// Script the answers of an OpenDigger hour (`YYYY-MM-DD-H`); turns OpenDigger on.
    fn od_hour(mut self, key: &str, answers: Vec<Archive>) -> Self {
        self.od = true;
        self.od_hours.push((key.to_string(), answers));
        self
    }

    /// Serve the fixture of this hour.
    fn fixture(self, key: &str) -> Self {
        self.hour(key, vec![fixture_hour(key)])
    }

    fn file(mut self, name: &str, content: &[u8]) -> Self {
        self.files.push((name.to_string(), content.to_vec()));
        self
    }

    /// Write `hide/hide.csv`.
    fn hide(self, csv: &str) -> Self {
        self.file("hide/hide.csv", csv.as_bytes())
    }

    /// The `skip_dates.yaml` content (default: an empty list).
    fn skip_dates(mut self, yaml: &str) -> Self {
        self.skip_dates = Some(yaml.to_string());
        self
    }

    fn no_skip_dates_file(mut self) -> Self {
        self.skip_dates = None;
        self
    }

    fn no_jsons_dir(mut self) -> Self {
        self.jsons_dir = false;
        self
    }

    /// Multi-threaded run (no `GHA2DB_ST`); stdout compared as a multiset.
    fn mt(mut self) -> Self {
        self.st = false;
        self.ordered = false;
        self
    }

    /// Lines starting with `prefix` are compared by prefix only.
    fn loose(mut self, prefix: &str) -> Self {
        self.loose.push(prefix.to_string());
        self
    }

    /// Skip the `Error: '…'` lines compare (Go panics outside `FatalOnError`).
    fn no_errors_compare(mut self) -> Self {
        self.compare_errors = false;
        self
    }

    /// Skip the stdout and database compares (runs whose outcome depends on
    /// where each inflater stops on corrupted data); only the exit codes and
    /// the archive requests must agree.
    fn no_output_compare(mut self) -> Self {
        self.compare_stdout = false;
        self.compare_data = false;
        self
    }

    /// Also compare the files left in `jsons/`.
    fn compare_jsons(mut self) -> Self {
        self.compare_jsons = true;
        self
    }

    fn tz(mut self, tz: &'static str) -> Self {
        self.tz = tz;
        self
    }
}

type TableDump = (Vec<String>, Vec<Vec<String>>);

struct Side {
    db: TestDb,
    affs: Option<TestDb>,
    archive: FakeGHArchive,
    od: FakeGHArchive,
    dir: TempDir,
    outs: Vec<Outcome>,
    bin_str: String,
}

fn mask_cell(v: &str) -> String {
    if let Some(c) = TIMESTAMP.captures(v) {
        if c[1].parse::<i32>().unwrap() >= 2026 {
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
        if l.starts_with("alloc:") {
            return "<gc>".to_string();
        }
        let l = l.replace(self.archive.base_url(), "<archive>/");
        let l = l.replace(self.od.base_url(), "<opendigger>/");
        let l = l.replace(&self.bin_str, "<bin>");
        let l = l.replace(&self.db.name, "<db>");
        let l = match &self.affs {
            Some(a) => l.replace(&a.name, "<affsdb>"),
            None => l,
        };
        let l = l.replace(&self.dir.path().to_string_lossy().to_string(), "<dir>");
        let l = DURATION.replace_all(&l, |c: &regex::Captures| {
            if is_go_duration(&c[2]) {
                format!("{}<dur>", &c[1])
            } else {
                c[0].to_string()
            }
        });
        let l = REMAIN.replace_all(&l, "$1 remain: <hours>");
        NOW.replace_all(&l, "<now>").to_string()
    }

    fn code(&self, i: usize) -> Option<i32> {
        self.outs[i].code
    }

    /// The masked stdout lines; the decoder error echoed after
    /// `<dt>: Cannot unmarshal:` + the JSON is replaced by `<decode error>`
    /// (jsoniter and serde word their errors differently).
    fn lines(&self, i: usize) -> Vec<String> {
        let mut v: Vec<String> = self.outs[i]
            .stdout_str()
            .lines()
            .map(|l| self.mask(l))
            .collect();
        let mut j = 0;
        while j < v.len() {
            // (no leading `: `: the `NOW` mask takes the colon after a 2026+ hour with it)
            if v[j].ends_with("Cannot unmarshal:") && j + 2 < v.len() {
                v[j + 2] = "<decode error>".to_string();
                j += 3;
            } else {
                j += 1;
            }
        }
        v
    }

    fn sorted_lines(&self, i: usize) -> Vec<String> {
        let mut v = self.lines(i);
        v.sort();
        v
    }

    /// The `Error: '…'` lines of stderr (fatal errors).
    fn errors(&self, i: usize) -> Vec<String> {
        self.outs[i]
            .stderr_str()
            .lines()
            .filter(|l| l.starts_with("Error: '"))
            .map(|l| self.mask(l))
            .collect()
    }

    fn expect_line(&self, i: usize, line: &str) {
        assert!(
            self.lines(i).iter().any(|l| l == line),
            "run #{i} of {} lacks line {line:?}:\n{}",
            self.bin_str,
            self.outs[i].stdout_str()
        );
    }

    fn expect_prefix(&self, i: usize, prefix: &str) {
        assert!(
            self.lines(i).iter().any(|l| l.starts_with(prefix)),
            "run #{i} of {} lacks a line starting with {prefix:?}:\n{}",
            self.bin_str,
            self.outs[i].stdout_str()
        );
    }

    fn count_prefix(&self, i: usize, prefix: &str) -> usize {
        self.lines(i)
            .iter()
            .filter(|l| l.starts_with(prefix))
            .count()
    }

    fn count(&self, sql: &str) -> i64 {
        let con = self.db.conn();
        let snap = cpg::snapshot(&con, sql, &[]);
        con.close();
        snap.rows[0][0].parse().unwrap()
    }

    fn column(&self, sql: &str) -> Vec<String> {
        let con = self.db.conn();
        let snap = cpg::snapshot(&con, sql, &[]);
        con.close();
        snap.column(0)
    }

    fn data(&self) -> Vec<BTreeMap<String, TableDump>> {
        let mut v = vec![dump_db(&self.db)];
        if let Some(a) = &self.affs {
            v.push(dump_db(a));
        }
        v
    }

    fn requests(&self) -> Vec<String> {
        self.archive
            .sorted_requests()
            .iter()
            .map(|r| self.mask(r))
            .collect()
    }

    /// The OpenDigger requests (paths, sorted, not masked: the hours matter).
    fn od_requests(&self) -> Vec<String> {
        self.od.sorted_requests()
    }

    /// Does the stdout of run `i` hold `line` once the OpenDigger and GH
    /// Archive base URLs are replaced by `<opendigger>/` and `<archive>/`
    /// (dates stay as they are, unlike in [`Side::lines`]).
    fn has_line(&self, i: usize, line: &str) -> bool {
        self.outs[i].stdout_str().lines().any(|l| {
            let l = l.replace(self.archive.base_url(), "<archive>/");
            let l = l.replace(self.od.base_url(), "<opendigger>/");
            l.ends_with(line)
        })
    }

    fn expect_od(&self, i: usize, line: &str) {
        assert!(
            self.has_line(i, line),
            "run #{i} of {} lacks line {line:?}:\n{}",
            self.bin_str,
            self.outs[i].stdout_str()
        );
    }

    /// The files of `jsons/` (name → raw content; broken chunks may hold
    /// invalid UTF-8).
    fn jsons_raw(&self) -> BTreeMap<String, Vec<u8>> {
        let mut res = BTreeMap::new();
        let dir = self.dir.path().join("jsons");
        if let Ok(rd) = fs::read_dir(&dir) {
            for e in rd {
                let e = e.unwrap();
                let name = e.file_name().to_string_lossy().to_string();
                res.insert(name, fs::read(e.path()).unwrap());
            }
        }
        res
    }

    /// The files of `jsons/` (name → content as lossy text).
    fn jsons(&self) -> BTreeMap<String, String> {
        self.jsons_raw()
            .into_iter()
            .map(|(k, v)| (k, String::from_utf8_lossy(&v).into_owned()))
            .collect()
    }
}

fn run_side(bin: &Path, case: &Case, suffix: &str) -> Option<Side> {
    let schema = fs::read_to_string(fixture("structure/full_structure.sql")).unwrap();
    let db = TestDb::fresh(&format!("gha2db_{}_{}", case.name, suffix))?;
    db.exec(&schema);
    for s in &case.seed {
        db.exec(s);
    }
    let affs = if case.affs {
        let a = TestDb::fresh(&format!("gha2db_{}_{}_affs", case.name, suffix))?;
        a.exec(&schema);
        for s in &case.affs_seed {
            a.exec(s);
        }
        Some(a)
    } else {
        None
    };
    let archive = FakeGHArchive::start();
    for (k, answers) in &case.hours {
        archive.hour(k, answers.clone());
    }
    let od = FakeGHArchive::start();
    for (k, answers) in &case.od_hours {
        od.hour(k, answers.clone());
    }
    let dir = TempDir::new().unwrap();
    if case.jsons_dir {
        fs::create_dir(dir.path().join("jsons")).unwrap();
    }
    if let Some(y) = &case.skip_dates {
        fs::write(dir.path().join("skip_dates.yaml"), y).unwrap();
    }
    for (name, content) in &case.files {
        let p = dir.path().join(name);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, content).unwrap();
    }
    let data_dir = leak(&format!("{}/", dir.path().to_string_lossy()));
    let bin_str = bin.to_string_lossy().to_string();
    let mut outs = Vec::new();
    for (i, args) in case.runs.iter().enumerate() {
        for (_, sql) in case.before_run.iter().filter(|(run, _)| *run == i) {
            db.exec(sql);
        }
        let mut inv = Invocation::new().cwd(dir.path());
        for (k, v) in db.env() {
            inv = inv.env(k, v);
        }
        inv = inv
            .env("GHA2DB_GHARCHIVE_URL", archive.base_url())
            .env("GHA2DB_OPENDIGGER_URL", od.base_url())
            .env("GHA2DB_LOCAL", "1")
            .env("GHA2DB_DATADIR", data_dir)
            .env("GHA2DB_HTTP_RETRY", "1")
            .env("TZ", case.tz);
        if case.st {
            inv = inv.env("GHA2DB_ST", "1");
        }
        if !case.od {
            inv = inv.env("GHA2DB_SKIP_OPENDIGGER", "1");
        }
        if let Some(a) = &affs {
            inv = inv.env("GHA2DB_AFFILIATIONS_DB", &a.name);
        }
        for (k, v) in &case.env {
            inv = inv.env(k, v);
        }
        for a in args {
            inv = inv.arg(a.clone());
        }
        outs.push(run(bin, &inv));
    }
    Some(Side {
        db,
        affs,
        archive,
        od,
        dir,
        outs,
        bin_str,
    })
}

fn check(case: Case) -> Option<(Side, Side)> {
    let rs = run_side(&rust_bin(), &case, "rs")?;
    let Some(go_bin) = go_bin() else {
        // Without the Go reference at least make sure the runs finished.
        return None;
    };
    let go = run_side(&go_bin, &case, "go").unwrap();
    for i in 0..case.runs.len() {
        let ctx = || {
            format!(
                "\ncase {} run #{i} {:?}\n--- go (code {:?}) stdout ---\n{}\n--- go stderr ---\n{}\n--- rust (code {:?}) stdout ---\n{}\n--- rust stderr ---\n{}\n",
                case.name,
                case.runs[i],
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
        if !case.compare_stdout {
        } else if case.ordered {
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
        if case.compare_errors {
            assert_eq!(
                loosen(go.errors(i)),
                loosen(rs.errors(i)),
                "Error lines differ{}",
                ctx()
            );
        }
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
        "archive requests differ (case {})",
        case.name
    );
    assert_eq!(
        go.od_requests(),
        rs.od_requests(),
        "OpenDigger requests differ (case {})",
        case.name
    );
    if case.compare_jsons {
        assert_eq!(
            go.jsons_raw(),
            rs.jsons_raw(),
            "jsons/ files differ (case {})",
            case.name
        );
    }
    Some((go, rs))
}

/// Run `f` on both sides.
fn both(sides: &Option<(Side, Side)>, f: impl Fn(&Side)) {
    if let Some((go, rs)) = sides {
        f(go);
        f(rs);
    }
}

const COMPILED: &str = "Compiled None, commit: None on None using None";
const USAGE: &str = "Arguments required: date_from_YYYY-MM-DD hour_from_HH date_to_YYYY-MM-DD hour_to_HH ['org1,org2,...,orgN' ['repo1,repo2,...,repoN']]";

// ---------------------------------------------------------------------------
// Arguments
// ---------------------------------------------------------------------------

#[test]
fn usage_no_args() {
    let s = check(
        Case::new("usage0")
            .args(&[])
            .args(&["2015-01-01", "15", "2015-01-01"]),
    );
    both(&s, |s| {
        for i in 0..2 {
            assert_eq!(s.code(i), Some(1));
            assert_eq!(s.lines(i), vec![COMPILED.to_string(), USAGE.to_string()]);
        }
        assert!(s.requests().is_empty());
        assert!(s.data()[0].is_empty());
    });
}

#[test]
fn bad_hour() {
    let s = check(
        Case::new("badhour")
            .args(&["2015-01-01", "1x", "2015-01-01", "15"])
            .args(&["2015-01-01", "15", "2015-01-01", "now-ish"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        assert_eq!(
            s.errors(0),
            vec!["Error: 'strconv.Atoi: parsing \"1x\": invalid syntax'".to_string()]
        );
        // The deferred commit roles update still runs while unwinding.
        s.expect_line(0, "Processing 0 commit roles using 1 CPUs");
        s.expect_line(0, "Updated 0/0 roles using 1 CPUs");
        assert_eq!(s.code(1), Some(2));
        assert_eq!(
            s.errors(1),
            vec!["Error: 'strconv.Atoi: parsing \"now-ish\": invalid syntax'".to_string()]
        );
        assert!(s.requests().is_empty());
    });
}

#[test]
fn bad_date() {
    let s = check(
        Case::new("baddate")
            .args(&["2015-13-01", "15", "2015-13-01", "15"])
            .args(&["2015-02-30", "15", "2015-03-01", "15"])
            .args(&["2015-01-01", "15", "2015/01/02", "15"])
            .args(&["2015-01-01", "25", "2015-01-01", "25"])
            .args(&["2015-01-01", "-5", "2015-01-01", "15"])
            .args(&["2015-01-01", "100", "2015-01-01", "15"]),
    );
    both(&s, |s| {
        for i in 0..6 {
            assert_eq!(s.code(i), Some(2), "run {i}");
            assert_eq!(s.errors(i).len(), 1, "run {i}");
        }
        assert!(s.errors(0)[0].contains("month out of range"));
        assert!(s.errors(1)[0].contains("day out of range"));
        assert!(s.errors(2)[0].contains("cannot parse"));
        assert!(s.errors(3)[0].contains("hour out of range"));
        assert!(s.requests().is_empty());
    });
}

#[test]
fn reversed_range() {
    let s = check(
        Case::new("reversed")
            .args(&["2015-01-01", "16", "2015-01-01", "15", "rust-lang"])
            .args(&["2015-01-02", "0", "2015-01-01", "23"]),
    );
    both(&s, |s| {
        for i in 0..2 {
            assert_eq!(s.code(i), Some(0));
            assert_eq!(s.count_prefix(i, "Working on"), 0);
            s.expect_prefix(i, "All done: ");
            s.expect_prefix(i, "Time: ");
        }
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2015-01-01 16:00:00 +0000 UTC - 2015-01-01 15:00:00 +0000 UTC rust-lang ",
        );
        assert!(s.requests().is_empty());
        assert!(s.data()[0].is_empty());
    });
}

#[test]
fn bad_regexp() {
    let s = check(
        Case::new("badre")
            // Go panics in `regexp.MustCompile` (no `Error:` line, exit 2); the
            // port reports the (differently worded) error through `FatalOnError`.
            .no_errors_compare()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "regexp:("])
            .args(&[
                "2015-01-01",
                "15",
                "2015-01-01",
                "15",
                "rust-lang",
                "regexp:[z-a]",
            ]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        assert!(s.outs[0].stderr_str().contains("regexp: Compile(`(`): "));
        assert_eq!(s.code(1), Some(2));
        assert!(s.outs[1]
            .stderr_str()
            .contains("regexp: Compile(`[z-a]`): "));
        for i in 0..2 {
            s.expect_line(i, "Processing 0 commit roles using 1 CPUs");
        }
        assert!(s.requests().is_empty());
    });
}

#[test]
fn missing_skip_dates_file() {
    let s = check(Case::new("noskipfile").no_skip_dates_file().args(&[
        "2015-01-01",
        "15",
        "2015-01-01",
        "15",
        "rust-lang",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        assert_eq!(
            s.errors(0),
            vec!["Error: 'open ./skip_dates.yaml: no such file or directory'".to_string()]
        );
        assert!(s.requests().is_empty());
    });
}

#[test]
fn skip_dates_file_from_data_dir() {
    // Without `GHA2DB_LOCAL` the file is read from `GHA2DB_DATADIR`.
    let s = check(
        Case::new("skipdatadir")
            .no_skip_dates_file()
            .file(
                "data/skip_dates.yaml",
                b"skip_dates:\n  - 2015-01-01T15:00:00Z\n",
            )
            .env("GHA2DB_LOCAL", "")
            .env("GHA2DB_DATADIR", "data/")
            .fixture(H2015)
            .args(&["2015-01-01", "15", "2015-01-01", "16", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Skipped 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(0, "Gave up on 2015-01-01 16:00:00 +0000 UTC");
        assert_eq!(s.requests(), vec!["/2015-01-01-16.json.gz".to_string()]);
    });
}

// ---------------------------------------------------------------------------
// New format ingestion
// ---------------------------------------------------------------------------

#[test]
fn rust_lang_2015() {
    let s = check(Case::new("rustlang").fixture(H2015).args(&[
        "2015-01-01",
        "15",
        "2015-01-01",
        "15",
        "rust-lang",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2015-01-01 15:00:00 +0000 UTC - 2015-01-01 15:00:00 +0000 UTC rust-lang ",
        );
        s.expect_line(0, "Working on 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(0, "Opened <archive>/2015-01-01-15.json.gz");
        s.expect_line(0, "Decompressed <archive>/2015-01-01-15.json.gz");
        s.expect_line(0, "Split <archive>/2015-01-01-15.json.gz, 146 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 145 JSONs, found 18 matching, events 18",
        );
        s.expect_line(0, "All done: <dur>");
        s.expect_line(0, "Processing 0 commit roles using 1 CPUs");
        s.expect_line(0, "Updated 0/0 roles using 1 CPUs");
        s.expect_line(0, "Time: <dur>");
        assert_eq!(s.count("select count(*) from gha_events"), 18);
        assert_eq!(
            s.column("select distinct org_login from gha_repos order by 1"),
            vec!["rust-lang".to_string()]
        );
        assert_eq!(
            s.column("select dt::text from gha_parsed"),
            vec!["2015-01-01 15:00:00".to_string()]
        );
        assert_eq!(s.requests(), vec!["/2015-01-01-15.json.gz".to_string()]);
    });
}

#[test]
fn all_events_2015() {
    let s =
        check(
            Case::new("all2015")
                .fixture(H2015)
                .args(&["2015-01-01", "15", "2015-01-01", "15"]),
        );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 145 JSONs, found 145 matching, events 145",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 145);
        assert!(s.count("select count(*) from gha_payloads") > 100);
        assert!(s.count("select count(*) from gha_actors") > 50);
    });
}

#[test]
fn all_event_types_2025() {
    let s =
        check(
            Case::new("all2025")
                .fixture(H2025)
                .args(&["2025-11-20", "12", "2025-11-20", "12"]),
        );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2025-11-20-12.json.gz: 191 JSONs, found 191 matching, events 191",
        );
        assert_eq!(s.count("select count(distinct type) from gha_events"), 16);
        assert!(s.count("select count(*) from gha_pull_requests") > 0);
        assert!(s.count("select count(*) from gha_reviews") > 0);
        assert!(s.count("select count(*) from gha_releases") > 0);
        assert!(s.count("select count(*) from gha_pages") > 0);
        // 2025 push payloads no longer carry commits.
        assert_eq!(s.count("select count(*) from gha_commits"), 0);
        assert!(s.count("select count(*) from gha_comments") > 0);
    });
}

#[test]
fn orgs_with_spaces_2020() {
    let s = check(Case::new("orgspaces").fixture(H2020).args(&[
        "2020-05-01",
        "10",
        "2020-05-01",
        "10",
        "dotnet, nextcloud,matrix-org , ",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2020-05-01 10:00:00 +0000 UTC - 2020-05-01 10:00:00 +0000 UTC +dotnet+matrix-org+nextcloud ",
        );
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 136 matching, events 136",
        );
        assert_eq!(
            s.column("select distinct org_login from gha_repos order by 1"),
            vec![
                "dotnet".to_string(),
                "matrix-org".to_string(),
                "nextcloud".to_string()
            ]
        );
    });
}

#[test]
fn repo_filter_2020() {
    let s = check(
        Case::new("repofilter")
            .fixture(H2020)
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "dotnet",
                "roslyn, aspnetcore",
            ])
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "dotnet,nextcloud",
                "server",
            ]),
    );
    both(&s, |s| {
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2020-05-01 10:00:00 +0000 UTC - 2020-05-01 10:00:00 +0000 UTC dotnet aspnetcore+roslyn",
        );
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 26 matching, events 26",
        );
        s.expect_line(
            1,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 13 matching, events 13",
        );
        assert_eq!(
            s.column("select distinct name from gha_repos order by 1"),
            vec![
                "dotnet/aspnetcore".to_string(),
                "dotnet/roslyn".to_string(),
                "nextcloud/server".to_string()
            ]
        );
    });
}

#[test]
fn full_names_2020() {
    let s = check(Case::new("fullnames").fixture(H2020).args(&[
        "2020-05-01",
        "10",
        "2020-05-01",
        "10",
        "dotnet/roslyn,nextcloud/server,aws",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(
            s.count("select count(*) from gha_events"),
            29 + s.count("select count(*) from gha_events where dup_repo_name like 'aws/%'")
        );
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name in ('dotnet/roslyn', 'nextcloud/server')"), 29);
        assert!(s.count("select count(*) from gha_events where dup_repo_name like 'aws/%'") > 0);
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name like 'dotnet/%' and dup_repo_name != 'dotnet/roslyn'"), 0);
    });
}

#[test]
fn exact_2020() {
    let s = check(
        Case::new("exact")
            .fixture(H2020)
            .env("GHA2DB_EXACT", "1")
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "dotnet/roslyn,nextcloud",
            ]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 58 matching, events 58",
        );
        // `dotnet/roslyn` is a full name hit, `nextcloud` still matches as an org.
        assert_eq!(
            s.column("select distinct name from gha_repos where org_login = 'dotnet' order by 1"),
            vec!["dotnet/roslyn".to_string()]
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'nextcloud/%'"),
            42
        );
        assert_eq!(s.count("select count(*) from gha_events"), 58);
    });
}

#[test]
fn regexp_filters_2020() {
    let s = check(
        Case::new("regexps")
            .fixture(H2020)
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "regexp:^(dotnet|aws)$",
            ])
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "dotnet",
                "regexp:^(roslyn|aspnetcore)$",
            ])
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "regexp:^dotnet/(roslyn|runtime)$",
            ])
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "regexp:^nextcloud$",
                "regexp:^(server|spreed)$",
            ]),
    );
    both(&s, |s| {
        for i in 0..4 {
            assert_eq!(s.code(i), Some(0));
        }
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2020-05-01 10:00:00 +0000 UTC - 2020-05-01 10:00:00 +0000 UTC  ",
        );
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 94 matching, events 94",
        );
        s.expect_line(
            1,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 26 matching, events 0",
        );
        assert!(
            s.count("select count(*) from gha_events where dup_repo_name = 'dotnet/runtime'") > 0
        );
        assert!(
            s.count("select count(*) from gha_events where dup_repo_name = 'nextcloud/server'") > 0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'matrix-org/%'"),
            0
        );
    });
}

#[test]
fn exclude_repos_2020() {
    let s = check(
        Case::new("exclude")
            .fixture(H2020)
            .env("GHA2DB_EXCLUDE_REPOS", "dotnet/roslyn,nextcloud/server")
            .args(&["2020-05-01", "10", "2020-05-01", "10", "dotnet,nextcloud"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name in ('dotnet/roslyn', 'nextcloud/server')"), 0);
        assert!(
            s.count("select count(*) from gha_events where dup_repo_name = 'dotnet/aspnetcore'")
                > 0
        );
        assert!(
            s.count("select count(*) from gha_events where dup_repo_name like 'nextcloud/%'") > 0
        );
    });
}

#[test]
fn exclude_orgs_2020() {
    // GHA2DB_EXCLUDE_ORGS: every repository of an excluded owner is rejected,
    // whatever the org/repo rules are (names, regexp, none).
    let s = check(
        Case::new("excludeorgs")
            .fixture(H2020)
            .env("GHA2DB_EXCLUDE_ORGS", "nextcloud,aws")
            .args(&["2020-05-01", "10", "2020-05-01", "10", "dotnet,nextcloud"])
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "regexp:^(dotnet|aws|matrix-org)$",
            ])
            .args(&["2020-05-01", "10", "2020-05-01", "10"]),
    );
    both(&s, |s| {
        for i in 0..3 {
            assert_eq!(s.code(i), Some(0));
        }
        // dotnet: 62 of the hour's 210 events (nextcloud's 42 are excluded)
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 62 matching, events 62",
        );
        // dotnet's 62 (stored by the first run) and matrix-org's 32 (aws's 32 are excluded)
        s.expect_line(
            1,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 94 matching, events 32",
        );
        // no rules: all 210 but nextcloud's 42 and aws's 32
        s.expect_line(
            2,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 136 matching, events 42",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 136);
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name like 'nextcloud/%' or dup_repo_name like 'aws/%'"), 0);
        assert_eq!(
            s.count("select count(*) from gha_repos where org_login in ('nextcloud', 'aws') or name like 'nextcloud/%' or name like 'aws/%'"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'dotnet/%'"),
            62
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'matrix-org/%'"),
            32
        );
        // the owner is compared, not a part of the name
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name = 'stefan-niedermann/nextcloud-notes'"), 1);
    });
}

#[test]
fn exclude_orgs_and_repos_2020() {
    // Both lists together; owners are compared exactly like the names:
    // `Nextcloud`, `dot` and `dotnet/runtime` exclude nothing.
    let s = check(
        Case::new("excludeboth")
            .fixture(H2020)
            .env("GHA2DB_EXCLUDE_REPOS", "dotnet/roslyn,nextcloud/server")
            .env(
                "GHA2DB_EXCLUDE_ORGS",
                "aws,,matrix-org,Nextcloud,dot,dotnet/runtime",
            )
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "regexp:^(dotnet|aws|nextcloud|matrix-org)$",
            ]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        // dotnet 62 - 16 (roslyn) and nextcloud 42 - 13 (server)
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 75 matching, events 75",
        );
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name in ('dotnet/roslyn', 'nextcloud/server')"), 0);
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name like 'aws/%' or dup_repo_name like 'matrix-org/%'"), 0);
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'dotnet/%'"),
            46
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'nextcloud/%'"),
            29
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name = 'dotnet/runtime'"),
            4
        );
    });
}

#[test]
fn exclude_orgs_exact_2020() {
    // Exact mode: a full repository name given as a rule is rejected too when its owner is excluded.
    let s = check(
        Case::new("excludeorgsexact")
            .fixture(H2020)
            .env("GHA2DB_EXACT", "1")
            .env("GHA2DB_EXCLUDE_ORGS", "dotnet")
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "dotnet/roslyn,nextcloud/server,nextcloud/spreed",
            ]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 23 matching, events 23",
        );
        assert_eq!(
            s.column("select distinct dup_repo_name from gha_events order by 1"),
            vec![
                "nextcloud/server".to_string(),
                "nextcloud/spreed".to_string()
            ]
        );
    });
}

#[test]
fn exclude_orgs_old_format_2013() {
    // Pre-2015 events: `organization/name`, or the name alone for a user's repository. A name without an
    // owner is never excluded by an owner: the repositories `gitlist` and `DineOn` stay, mozilla's 33 events go.
    let s = check(
        Case::new("excludeorgsold")
            .fixture(H2013)
            .env("GHA2DB_OLDFMT", "1")
            .env("GHA2DB_EXCLUDE_ORGS", "mozilla,gitlist,DineOn")
            .args(&["2013-06-01", "10", "2013-06-01", "10"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_prefix(
            0,
            "Parsed: <archive>/2013-06-01-10.json.gz: 171 JSONs, found ",
        );
        // 156 events with a repository (see old_format_2013) minus mozilla's 33
        assert_eq!(s.count("select count(*) from gha_events"), 123);
        assert_eq!(
            s.count("select count(*) from gha_repos where org_login = 'mozilla' or name like 'mozilla/%'"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name = 'gitlist'"),
            25
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name = 'DineOn'"),
            23
        );
        // old-format rows keep the bare repository name; the organization is in gha_repos
        assert_eq!(
            s.column("select name from gha_repos where org_login = 'adobe' order by 1"),
            vec!["brackets".to_string(), "brackets-phonegap".to_string()]
        );
        assert_eq!(s.count("select count(*) from gha_events where dup_repo_name in ('brackets', 'brackets-phonegap')"), 11);
    });
}

#[test]
fn actors_filter_2020() {
    let s = check(
        Case::new("actors")
            .fixture(H2020)
            .env("GHA2DB_ACTORS_FILTER", "1")
            .env("GHA2DB_ACTORS_ALLOW", "^(msftbot\\[bot\\]|rullzer)$")
            .args(&["2020-05-01", "10", "2020-05-01", "10"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2020-05-01-10.json.gz: 210 JSONs, found 23 matching, events 23",
        );
        assert_eq!(
            s.column("select distinct dup_actor_login from gha_events order by 1"),
            vec!["msftbot[bot]".to_string(), "rullzer".to_string()]
        );
    });
}

#[test]
fn actors_forbid_2020() {
    let s = check(
        Case::new("actorsforbid")
            .fixture(H2020)
            .env("GHA2DB_ACTORS_FILTER", "1")
            .env("GHA2DB_ACTORS_FORBID", "bot")
            .env("GHA2DB_ACTORS_ALLOW", "^[a-z]")
            .args(&["2020-05-01", "10", "2020-05-01", "10"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(
            s.count("select count(*) from gha_events where dup_actor_login like '%bot%'"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_actor_login !~ '^[a-z]'"),
            0
        );
        assert!(s.count("select count(*) from gha_events") > 100);
    });
}

#[test]
fn actors_filter_disabled_2020() {
    // Without `GHA2DB_ACTORS_FILTER` the allow/forbid regexps are ignored.
    let s = check(
        Case::new("actorsoff")
            .fixture(H2020)
            .env("GHA2DB_ACTORS_ALLOW", "^nobody$")
            .args(&["2020-05-01", "10", "2020-05-01", "10", "matrix-org"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(s.count("select count(*) from gha_events") > 10);
    });
}

#[test]
fn hidden_actors_2020() {
    let s = check(
        Case::new("hidden")
            .fixture(H2020)
            .hide(&format!("sha1\n{RULLZER_SHA1}\n{BABOLIVIER_SHA1}\n"))
            .args(&[
                "2020-05-01",
                "10",
                "2020-05-01",
                "10",
                "nextcloud,matrix-org",
            ]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count("select count(*) from gha_events where dup_actor_login in ('rullzer', 'babolivier')"), 0);
        assert!(
            s.count(&format!(
                "select count(*) from gha_events where dup_actor_login = 'anon-{RULLZER_SHA1}'"
            )) > 0
        );
        assert!(
            s.count(&format!(
                "select count(*) from gha_actors where login = 'anon-{BABOLIVIER_SHA1}'"
            )) > 0
        );
    });
}

#[test]
fn debug_output_2015() {
    let s = check(
        Case::new("debug")
            .fixture(H2015)
            .env("GHA2DB_DEBUG", "1")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "lib.ReadFile('./skip_dates.yaml'): ok");
        assert_eq!(
            s.count_prefix(0, "Processed: '2015-01-01 15:00:00 +0000 UTC' event: "),
            18
        );
        s.expect_line(
            0,
            "Processed: '2015-01-01 15:00:00 +0000 UTC' event: 2489654310",
        );
    });
}

#[test]
fn json_out_2015() {
    let s = check(
        Case::new("jsonout")
            .fixture(H2015)
            .env("GHA2DB_JSON", "1")
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        let files = s.jsons();
        assert_eq!(files.len(), 18);
        assert!(files.contains_key("1420124400_2489654310.json"));
        assert!(files["1420124400_2489654310.json"].starts_with("{\n  \"actor\": {"));
        assert!(files["1420124400_2489654310.json"].contains("\n  \"id\": \"2489654310\","));
        assert_eq!(s.count("select count(*) from gha_events"), 18);
    });
}

#[test]
fn no_db_2015() {
    let s = check(
        Case::new("nodb")
            .fixture(H2015)
            .env("GHA2DB_JSON", "1")
            .env("GHA2DB_NODB", "1")
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 145 JSONs, found 18 matching, events 0",
        );
        assert_eq!(s.jsons().len(), 18);
        assert!(s.data()[0].is_empty());
    });
}

#[test]
fn json_out_without_jsons_dir() {
    let s = check(
        Case::new("nojsonsdir")
            .fixture(H2015)
            .env("GHA2DB_JSON", "1")
            .no_jsons_dir()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        assert_eq!(
            s.errors(0),
            vec![
                "Error: 'open jsons/1420124400_2489654310.json: no such file or directory'"
                    .to_string()
            ]
        );
    });
}

#[test]
fn rerun_2015() {
    let s = check(
        Case::new("rerun")
            .fixture(H2015)
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"])
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang,kaltura"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.code(1), Some(0));
        assert_eq!(s.count_prefix(1, "event id collision"), 0);
        assert!(s.count("select count(*) from gha_events") > 18);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
        assert_eq!(
            s.requests(),
            vec![
                "/2015-01-01-15.json.gz".to_string(),
                "/2015-01-01-15.json.gz".to_string()
            ]
        );
    });
}

#[test]
fn new_event_id_collision() {
    // A different event already stored under the same id is reported and the
    // new one skipped.
    let s = check(
        Case::new("collision")
            .fixture(H2015)
            .seed("insert into gha_events(id, type, actor_id, repo_id, created_at, org_id, dup_actor_login, dup_repo_name) values (2489654310, 'WatchEvent', 7, 8, '2015-01-01 15:07:05', null, 'someone', 'some/repo')")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "event id collision: id 2489654310 already exists as (WatchEvent, some/repo, 2015-01-01 15:07:05 +0000 +0000), new event (IssueCommentEvent, rust-lang/cargo, 2015-01-01 15:07:05 +0000 UTC) skipped",
        );
        assert_eq!(
            s.count(
                "select count(*) from gha_events where id = 2489654310 and type = 'WatchEvent'"
            ),
            1
        );
    });
}

#[test]
fn banded_ids_after_epoch() {
    // The 2025 hour re-stamped after the native id band epoch: every event is
    // stored as `raw id + band * 10^12` (band 2 = PushEvent/CreateEvent/
    // DeleteEvent, band 1 = everything else), every payload row points at the
    // banded id, an old event stored under the raw id of a new one no longer
    // makes the writer drop the new one, and a rerun stores nothing twice.
    let lines = future_lines();
    let s = check(
        Case::new("banded")
            .hour(H2030, vec![Archive::lines(&lines)])
            .seed("insert into gha_events(id, type, actor_id, repo_id, created_at, org_id, dup_actor_login, dup_repo_name) values (4805811501, 'WatchEvent', 7, 8, '2021-02-12 18:02:19', null, 'someone', 'some/repo')")
            .args(&["2030-01-01", "0", "2030-01-01", "0"])
            .args(&["2030-01-01", "0", "2030-01-01", "0"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.code(1), Some(0));
        // (the `NOW` mask turns the 2030 hour into `<now>`)
        s.expect_line(
            0,
            "Parsed: <archive>/<now>.json.gz: 191 JSONs, found 191 matching, events 191",
        );
        assert_eq!(s.count_prefix(0, "event id collision"), 0);
        assert_eq!(s.count_prefix(1, "event id collision"), 0);
        // the seeded raw 2021 event and the banded 2030 one with the same GitHub id coexist
        assert_eq!(s.count("select count(*) from gha_events"), 192);
        assert_eq!(
            s.count(
                "select count(*) from gha_events where id = 4805811501 and type = 'WatchEvent'"
            ),
            1
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id = 1004805811501 and type = 'PullRequestReviewEvent' and created_at = '2030-01-01 00:00:00'"),
            1
        );
        // no raw id after the epoch, bands by type
        assert_eq!(
            s.count("select count(*) from gha_events where created_at >= '2030-01-01' and id < 1000000000000"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id / 1000000000000 = 2"),
            90
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id / 1000000000000 = 2 and type not in ('PushEvent', 'CreateEvent', 'DeleteEvent')"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id / 1000000000000 = 1"),
            101
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id / 1000000000000 = 1 and type in ('PushEvent', 'CreateEvent', 'DeleteEvent')"),
            0
        );
        assert_eq!(
            s.count("select count(distinct type) from gha_events where id >= 1000000000000"),
            16
        );
        // `id % 10^12` is the GitHub id (the jsons/ files are named by it)
        assert_eq!(
            s.count("select count(*) from gha_events where id >= 1000000000000 and id % 1000000000000 not between 4805811501 and 6110548226"),
            0
        );
        // every `event_id` of every payload table points at a banded event
        let tables = s.column(
            "select table_name from information_schema.columns where table_schema = 'public' and column_name = 'event_id' order by 1",
        );
        assert!(tables.len() >= 20, "{tables:?}");
        let mut filled = 0;
        for t in &tables {
            let n = s.count(&format!("select count(*) from \"{t}\""));
            if n > 0 {
                filled += 1;
            }
            assert_eq!(
                s.count(&format!(
                    "select count(*) from \"{t}\" where event_id < 1000000000000"
                )),
                0,
                "{t}: raw event_id"
            );
            assert_eq!(
                s.count(&format!("select count(*) from \"{t}\" x where not exists (select 1 from gha_events e where e.id = x.event_id)")),
                0,
                "{t}: dangling event_id"
            );
        }
        assert!(filled >= 10, "only {filled} payload tables filled");
        assert_eq!(s.count("select count(*) from gha_payloads"), 191);
        assert!(
            s.count("select count(*) from gha_pull_requests where event_id / 1000000000000 = 1")
                > 0
        );
        assert!(
            s.count("select count(*) from gha_payloads where event_id / 1000000000000 = 2") > 0
        );
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
        assert_eq!(
            s.requests(),
            vec!["/<now>.json.gz".to_string(), "/<now>.json.gz".to_string()]
        );
    });
}

#[test]
fn raw_ids_before_epoch() {
    // The same 2025 hour on its real date: nothing is banded (history untouched).
    let s =
        check(
            Case::new("unbanded")
                .fixture(H2025)
                .args(&["2025-11-20", "12", "2025-11-20", "12"]),
        );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        assert_eq!(
            s.count("select count(*) from gha_events where id >= 1000000000000"),
            0
        );
        assert_eq!(
            s.count("select count(*) from gha_payloads where event_id >= 1000000000000"),
            0
        );
    });
}

// ---------------------------------------------------------------------------
// Old (pre-2015) format
// ---------------------------------------------------------------------------

#[test]
fn old_format_2013() {
    let s = check(
        Case::new("old2013")
            .fixture(H2013)
            .env("GHA2DB_OLDFMT", "1")
            .args(&["2013-06-01", "10", "2013-06-01", "10"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_prefix(
            0,
            "Parsed: <archive>/2013-06-01-10.json.gz: 171 JSONs, found ",
        );
        assert!(s.count("select count(*) from gha_events") > 100);
        // Events without a repository (gists, follows) are not repo hits.
        assert_eq!(
            s.count("select count(*) from gha_events where type in ('GistEvent', 'FollowEvent')"),
            0
        );
        // Wall clocks of the `-07:00` stamps are kept (147 at 10:xx, 9 at 09:xx).
        assert_eq!(s.count("select count(*) from gha_events"), 156);
        assert_eq!(s.count("select count(*) from gha_events where created_at::date = '2013-06-01' and extract(hour from created_at) = 10"), 147);
        assert_eq!(s.count("select count(*) from gha_events where created_at::date = '2013-06-01' and extract(hour from created_at) = 9"), 9);
    });
}

#[test]
fn old_format_orgs_2013() {
    let s = check(
        Case::new("old2013orgs")
            .fixture(H2013)
            .env("GHA2DB_OLDFMT", "1")
            .args(&["2013-06-01", "10", "2013-06-01", "10", "mozilla,adobe"])
            .args(&[
                "2013-06-01",
                "10",
                "2013-06-01",
                "10",
                "mozilla",
                "regexp:^(rust|servo)$",
            ]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_prefix(
            0,
            "Parsed: <archive>/2013-06-01-10.json.gz: 171 JSONs, found ",
        );
        assert_eq!(
            s.column("select distinct org_login from gha_repos order by 1"),
            vec!["adobe".to_string(), "mozilla".to_string()]
        );
    });
}

#[test]
fn old_format_2014_rerun() {
    // Bug 41: re-running old-format hours must not report id collisions
    // (the -08:00 wall clocks are stored in a zone-less column).
    let s = check(
        Case::new("old2014")
            .fixture(H2014)
            .env("GHA2DB_OLDFMT", "1")
            .args(&["2014-12-31", "23", "2014-12-31", "23"])
            .args(&["2014-12-31", "23", "2014-12-31", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.code(1), Some(0));
        s.expect_prefix(
            0,
            "Parsed: <archive>/2014-12-31-23.json.gz: 116 JSONs, found ",
        );
        assert_eq!(s.count_prefix(0, "event id collision"), 0);
        assert_eq!(s.count_prefix(1, "event id collision"), 0);
        assert!(s.count("select count(*) from gha_events") > 100);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn old_format_collision() {
    let eid = hash_strings(&["PushEvent", "fujimura", "hi", "2014-12-31 23:08:06"]);
    let s = check(
        Case::new("oldcollision")
            .fixture(H2014)
            .env("GHA2DB_OLDFMT", "1")
            .seed(&format!("insert into gha_events(id, type, actor_id, repo_id, created_at, org_id, dup_actor_login, dup_repo_name) values ({eid}, 'WatchEvent', 7, 8, '2014-12-31 23:08:06', null, 'someone', 'some/repo')"))
            .args(&["2014-12-31", "23", "2014-12-31", "23", "fujimura"])
            .args(&["2014-12-31", "23", "2014-12-31", "23", "", "hi"]),
    );
    both(&s, |s| {
        // Old-format repos without an organization have no org part, so the
        // `fujimura` org filter hits nothing…
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2014-12-31-23.json.gz: 116 JSONs, found 0 matching, events 0",
        );
        // …while the `hi` repo filter does, and the seeded id collides.
        assert_eq!(s.code(1), Some(0));
        s.expect_line(
            1,
            &format!("event id collision: id {eid} already exists as (WatchEvent, some/repo, 2014-12-31 23:08:06 +0000 +0000), new event (PushEvent, hi, 2014-12-31 23:08:06 -0800 -0800) skipped"),
        );
        assert_eq!(s.count_prefix(1, "event id collision"), 1);
        // 12 hits: 1 collision + 2 identical `CreateEvent`s sharing an id.
        s.expect_line(
            1,
            "Parsed: <archive>/2014-12-31-23.json.gz: 116 JSONs, found 12 matching, events 10",
        );
        assert_eq!(
            s.count("select count(*) from gha_events where type = 'WatchEvent'"),
            1
        );
        assert_eq!(s.count("select count(*) from gha_events"), 11);
    });
}

#[test]
fn new_format_on_old_json() {
    // Decoding old-format JSONs as new-format ones fails (`actor` is a
    // string); every JSON is skipped and, with `GHA2DB_JSON`, dumped to
    // `jsons/error_*.json`.
    let s = check(
        Case::new("newonold")
            .fixture(H2014)
            .env("GHA2DB_JSON", "1")
            .loose("Error(2014-12-31-23): ")
            .compare_jsons()
            .args(&["2014-12-31", "23", "2014-12-31", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2014-12-31-23.json.gz: 116 JSONs, found 0 matching, events 0",
        );
        assert_eq!(s.count_prefix(0, "Error(2014-12-31-23): "), 116);
        let files = s.jsons();
        assert_eq!(files.len(), 116);
        assert!(files.contains_key("error_2014-12-31-23-1-117.json"));
        assert_eq!(s.count("select count(*) from gha_events"), 0);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

// ---------------------------------------------------------------------------
// Broken JSONs, empty and missing hours, transport errors
// ---------------------------------------------------------------------------

/// The 2015 fixture as raw bytes after `edit` reshaped its lines (NUL
/// bytes, glued events, invalid UTF-8 — things `Archive::lines` cannot carry).
fn damaged_2015(edit: impl FnOnce(&mut Vec<Vec<u8>>)) -> Archive {
    let mut lines: Vec<Vec<u8>> = fixture_lines(H2015)
        .into_iter()
        .map(String::into_bytes)
        .collect();
    edit(&mut lines);
    let mut body = Vec::new();
    for l in &lines {
        body.extend_from_slice(l);
        body.push(b'\n');
    }
    Archive::gz(gzip(&body))
}

#[test]
fn broken_json_skipped() {
    // Every line is a well-formed JSON that does not decode as an event
    // (`created_at` is not RFC3339): skipped and reported, never fatal;
    // nothing is saved without `GHA2DB_JSON`.
    let s = check(
        Case::new("brokenskip")
            .fixture(H_BROKEN)
            .loose("Error(2012-03-11-12): ")
            .compare_jsons()
            .args(&["2012-03-11", "12", "2012-03-11", "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Split <archive>/2012-03-11-12.json.gz, 4 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2012-03-11-12.json.gz: 3 JSONs, found 0 matching, events 0",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2012-03-11-12.json.gz: 3 broken JSON chunk(s) skipped, 0 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error(2012-03-11-12): "), 3);
        assert_eq!(
            s.count_prefix(0, "2012-03-11 12:00:00 +0000 UTC: Cannot unmarshal:"),
            3
        );
        assert_eq!(
            s.count_prefix(0, "2012-03-11 12:00:00 +0000 UTC: JSON Unmarshal failed"),
            0
        );
        assert!(s.errors(0).is_empty());
        // The chunk is echoed as is before the decoder error.
        assert!(s.outs[0]
            .stdout_str()
            .contains("\"created_at\":\"2012/03/11 12:00:00 -0700\""));
        assert_eq!(
            s.count_prefix(0, "2012-03-11-12: cannot save broken JSON: "),
            0
        );
        assert!(s.jsons().is_empty());
        assert_eq!(s.count("select count(*) from gha_events"), 0);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn broken_json_saved() {
    // With `GHA2DB_JSON` every skipped chunk is saved as is to
    // `jsons/error_<hour>-<line>-<lines>.json`.
    let s = check(
        Case::new("brokensaved")
            .fixture(H_BROKEN)
            .env("GHA2DB_JSON", "1")
            .loose("Error(2012-03-11-12): ")
            .compare_jsons()
            .args(&["2012-03-11", "12", "2012-03-11", "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Split <archive>/2012-03-11-12.json.gz, 4 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2012-03-11-12.json.gz: 3 JSONs, found 0 matching, events 0",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2012-03-11-12.json.gz: 3 broken JSON chunk(s) skipped, 0 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error(2012-03-11-12): "), 3);
        assert_eq!(
            s.count_prefix(0, "2012-03-11-12: cannot save broken JSON: "),
            0
        );
        assert!(s.errors(0).is_empty());
        let files = s.jsons();
        assert_eq!(
            files.keys().cloned().collect::<Vec<_>>(),
            vec![
                "error_2012-03-11-12-1-4.json".to_string(),
                "error_2012-03-11-12-2-4.json".to_string(),
                "error_2012-03-11-12-3-4.json".to_string()
            ]
        );
        assert!(files["error_2012-03-11-12-1-4.json"].contains("\"actor\":\"izzm\""));
        assert_eq!(s.count("select count(*) from gha_events"), 0);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn broken_json_unwritable() {
    // `GHA2DB_JSON` without a `jsons/` directory: saving a skipped chunk is
    // best effort — reported on stdout, never fatal (an event file would be).
    let s = check(
        Case::new("brokenunwritable")
            .fixture(H_BROKEN)
            .env("GHA2DB_JSON", "1")
            .no_jsons_dir()
            .loose("Error(2012-03-11-12): ")
            .args(&["2012-03-11", "12", "2012-03-11", "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "Parsed: <archive>/2012-03-11-12.json.gz: 3 JSONs, found 0 matching, events 0",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2012-03-11-12.json.gz: 3 broken JSON chunk(s) skipped, 0 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error(2012-03-11-12): "), 3);
        for n in 1..=3 {
            s.expect_line(
                0,
                &format!(
                    "2012-03-11-12: cannot save broken JSON: open jsons/error_2012-03-11-12-{n}-4.json: no such file or directory"
                ),
            );
        }
        assert!(s.errors(0).is_empty());
        assert!(!s.dir.path().join("jsons").exists());
        assert_eq!(s.count("select count(*) from gha_events"), 0);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn nul_glued_events_2015() {
    // The 2023-05-14 19:00 damage: an event, 1409 NUL bytes and a second
    // event glued on the same line; another event padded with NULs. All of
    // them are recovered, nothing is skipped.
    let s = check(
        Case::new("nulglued")
            .hour(
                H2015,
                vec![damaged_2015(|ls| {
                    let glued = ls.remove(50);
                    ls[48].extend(std::iter::repeat_n(0u8, 1409));
                    ls[48].extend_from_slice(&glued);
                    ls[51].extend_from_slice(&[0, 0, 0]);
                })],
            )
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Split <archive>/2015-01-01-15.json.gz, 145 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 144 JSONs, found 18 matching, events 18",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2015-01-01-15.json.gz: 0 broken JSON chunk(s) skipped, 3 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error("), 0);
        assert_eq!(s.count_prefix(0, "Gave up"), 0);
        assert!(s.errors(0).is_empty());
        assert!(s.jsons().is_empty());
        assert_eq!(s.count("select count(*) from gha_events"), 18);
        assert_eq!(
            s.count(
                "select count(*) from gha_events where id in (2489654310, 2489654986, 2489655645)"
            ),
            3
        );
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn nul_cut_event_2015() {
    // Pieces separated by NUL runs: two whole events around an event cut in
    // half (inside its `created_at` key) — the halves are skipped and (with
    // `GHA2DB_JSON`) saved as `-49-144.json` / `-49-144-2.json` next to the
    // event files, the events are recovered.
    let lines: Vec<Vec<u8>> = fixture_lines(H2015)
        .into_iter()
        .map(String::into_bytes)
        .collect();
    let cut = lines[50]
        .windows(12)
        .position(|w| w == b"\"created_at\"")
        .unwrap()
        + 5;
    let (half1, half2) = lines[50].split_at(cut);
    let trim = |b: &[u8]| {
        String::from_utf8_lossy(b)
            .trim_matches([' ', '\t', '\r', '\n'])
            .to_string()
    };
    let (half1_s, half2_s) = (trim(half1), trim(half2));
    let s = check(
        Case::new("nulcut")
            .hour(
                H2015,
                vec![damaged_2015(|ls| {
                    let third = ls.remove(52);
                    let second = ls.remove(50);
                    let (a, b) = second.split_at(cut);
                    ls[48].push(0);
                    ls[48].extend_from_slice(a);
                    ls[48].extend_from_slice(&[0, 0]);
                    ls[48].extend_from_slice(b);
                    ls[48].push(0);
                    ls[48].extend_from_slice(&third);
                })],
            )
            .env("GHA2DB_JSON", "1")
            .loose("Error(2015-01-01-15): ")
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Split <archive>/2015-01-01-15.json.gz, 144 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 143 JSONs, found 17 matching, events 17",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2015-01-01-15.json.gz: 2 broken JSON chunk(s) skipped, 2 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error(2015-01-01-15): "), 2);
        assert_eq!(
            s.count_prefix(0, "2015-01-01 15:00:00 +0000 UTC: Cannot unmarshal:"),
            2
        );
        assert!(s.errors(0).is_empty());
        let files = s.jsons();
        assert_eq!(files.len(), 19);
        assert_eq!(files.keys().filter(|k| k.starts_with("error_")).count(), 2);
        assert!(files.contains_key("1420124400_2489654310.json"));
        assert_eq!(files["error_2015-01-01-15-49-144.json"], half1_s);
        assert_eq!(files["error_2015-01-01-15-49-144-2.json"], half2_s);
        assert_eq!(s.count("select count(*) from gha_events"), 17);
        assert_eq!(
            s.count("select count(*) from gha_events where id in (2489654310, 2489655645)"),
            2
        );
        assert_eq!(
            s.count("select count(*) from gha_events where id = 2489654986"),
            0
        );
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn garbage_lines_2015() {
    // Other damage on one hour: an event followed by garbage, two events
    // glued without any separator, a line that is not JSON at all, an event
    // holding invalid UTF-8 (skipped whole: it could not be stored anyway)
    // and a line of NULs only (nothing to recover, nothing to report).
    let s = check(
        Case::new("garbage")
            .hour(
                H2015,
                vec![damaged_2015(|ls| {
                    let pos = ls[55]
                        .windows(15)
                        .position(|w| w == b"rust-lang/regex")
                        .unwrap();
                    ls[55].insert(pos + 13, 0xff);
                    let glued = ls.remove(52);
                    ls[50].extend_from_slice(&glued);
                    ls[48].extend_from_slice(b" garbage");
                    ls.insert(0, b"not json at all".to_vec());
                    ls.insert(0, vec![0, 0, 0, 0]);
                })],
            )
            .env("GHA2DB_JSON", "1")
            .loose("Error(2015-01-01-15): ")
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Split <archive>/2015-01-01-15.json.gz, 147 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 146 JSONs, found 17 matching, events 17",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2015-01-01-15.json.gz: 3 broken JSON chunk(s) skipped, 3 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error(2015-01-01-15): "), 3);
        assert!(s.errors(0).is_empty());
        let files = s.jsons_raw();
        assert_eq!(files.len(), 20);
        assert_eq!(
            files
                .keys()
                .filter(|k| k.starts_with("error_"))
                .cloned()
                .collect::<Vec<_>>(),
            vec![
                "error_2015-01-01-15-2-147.json".to_string(),
                "error_2015-01-01-15-51-147.json".to_string(),
                "error_2015-01-01-15-57-147.json".to_string()
            ]
        );
        assert_eq!(files["error_2015-01-01-15-2-147.json"], b"not json at all");
        assert_eq!(files["error_2015-01-01-15-51-147.json"], b"garbage");
        let bad = &files["error_2015-01-01-15-57-147.json"];
        assert!(bad.starts_with(b"{\"id\":\"2489656950\"") && bad.contains(&0xff));
        // The invalid byte is dropped from the echoed chunk.
        assert!(s.outs[0].stdout_str().contains("rust-lang/regex\""));
        assert_eq!(s.count("select count(*) from gha_events"), 17);
        assert_eq!(
            s.count("select count(*) from gha_events where id = 2489656950"),
            0
        );
        assert_eq!(
            s.count(
                "select count(*) from gha_events where id in (2489654310, 2489654986, 2489655645)"
            ),
            3
        );
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn nul_glued_old_format_2013() {
    let lines = fixture_lines(H2013);
    let mut glued = lines[0].clone();
    glued.push_str(&"\0".repeat(1409));
    glued.push_str(&lines[1]);
    let mut damaged = vec![glued];
    damaged.extend(lines[2..].iter().cloned());
    let s = check(
        Case::new("nulold")
            .hour(H2013, vec![Archive::lines(&damaged)])
            .env("GHA2DB_OLDFMT", "1")
            .args(&["2013-06-01", "10", "2013-06-01", "10"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_prefix(
            0,
            "Parsed: <archive>/2013-06-01-10.json.gz: 170 JSONs, found ",
        );
        s.expect_line(
            0,
            "Recovered <archive>/2013-06-01-10.json.gz: 0 broken JSON chunk(s) skipped, 2 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error("), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 156);
        assert_eq!(
            s.count("select count(*) from gha_events where dup_actor_login = 'Ang3lus' and type in ('IssuesEvent', 'IssueCommentEvent')"),
            2
        );
    });
}

#[test]
fn empty_hour() {
    let s = check(Case::new("emptyhour").fixture(H_EMPTY).args(&[
        "2012-03-10",
        "15",
        "2012-03-10",
        "15",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Decompressed <archive>/2012-03-10-15.json.gz");
        s.expect_line(0, "Split <archive>/2012-03-10-15.json.gz, 1 JSONs");
        s.expect_line(
            0,
            "Parsed: <archive>/2012-03-10-15.json.gz: 0 JSONs, found 0 matching, events 0",
        );
        assert_eq!(
            s.column("select dt::text from gha_parsed"),
            vec!["2012-03-10 15:00:00".to_string()]
        );
    });
}

#[test]
fn hour_not_found() {
    let s = check(
        Case::new("notfound")
            .hour(
                "2015-01-01-16",
                vec![Archive::not_found("2015-01-01-16.json.gz")],
            )
            .args(&["2015-01-01", "16", "2015-01-01", "16", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "2015-01-01 16:00:00 +0000 UTC: No data yet, gzip reader:",
        );
        s.expect_line(0, "gzip: invalid header");
        s.expect_line(0, "Gave up on 2015-01-01 16:00:00 +0000 UTC");
        assert_eq!(s.count_prefix(0, "Opened"), 0);
        assert!(s.data()[0].is_empty());
        assert_eq!(s.requests(), vec!["/2015-01-01-16.json.gz".to_string()]);
    });
}

#[test]
fn hour_empty_body() {
    let s = check(
        Case::new("emptybody")
            .hour("2015-01-01-16", vec![Archive::empty()])
            .hour(
                "2015-01-01-17",
                vec![Archive::raw(
                    200,
                    "application/x-gzip",
                    vec![0x1f, 0x8b, 0x08],
                )],
            )
            .args(&["2015-01-01", "16", "2015-01-01", "17", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "2015-01-01 16:00:00 +0000 UTC: No data yet, gzip reader:",
        );
        s.expect_line(0, "EOF");
        s.expect_line(
            0,
            "2015-01-01 17:00:00 +0000 UTC: No data yet, gzip reader:",
        );
        s.expect_line(0, "unexpected EOF");
        assert_eq!(s.count_prefix(0, "Gave up on"), 2);
    });
}

#[test]
fn hour_truncated() {
    // The archive keeps serving a cut .gz: after the last retry the hour is
    // parsed from the bytes that did inflate (the cut last line is skipped
    // by the broken-JSON recovery) and marked as parsed.
    let lines = fixture_lines(H2015);
    let s = check(
        Case::new("truncated")
            .hour("2015-01-01-15", vec![Archive::truncated(&lines, 20000)])
            .loose("Error(2015-01-01-15): ")
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Opened <archive>/2015-01-01-15.json.gz");
        s.expect_line(
            0,
            "2015-01-01 15:00:00 +0000 UTC: Error (no data yet, ioutil readall):",
        );
        s.expect_line(0, "unexpected EOF");
        s.expect_prefix(0, "2015-01-01 15:00:00 +0000 UTC: Recovered ");
        assert_eq!(
            s.count_prefix(0, "2015-01-01 15:00:00 +0000 UTC: Recovered "),
            1
        );
        assert!(s.lines(0).iter().any(|l| l
            .starts_with("2015-01-01 15:00:00 +0000 UTC: Recovered ")
            && l.ends_with(" bytes from broken archive after 1 attempt(s), continuing")));
        s.expect_line(0, "Decompressed <archive>/2015-01-01-15.json.gz");
        s.expect_prefix(0, "Split <archive>/2015-01-01-15.json.gz, ");
        s.expect_prefix(0, "Parsed: <archive>/2015-01-01-15.json.gz: ");
        s.expect_line(
            0,
            "Recovered <archive>/2015-01-01-15.json.gz: 1 broken JSON chunk(s) skipped, 0 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Gave up"), 0);
        assert!(s.errors(0).is_empty());
        assert!(s.jsons().is_empty());
        let n = s.count("select count(*) from gha_events");
        assert!(n > 0 && n < 145, "{n} events");
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn hour_bad_checksum() {
    // A .gz with a wrong CRC-32 trailer inflates completely: everything is
    // used after the last retry.
    let mut body = fs::read(fixture(&format!("gha2db/{H2015}.json.gz"))).unwrap();
    let n = body.len();
    body[n - 6] ^= 0xff;
    let s = check(
        Case::new("badcrc")
            .hour("2015-01-01-15", vec![Archive::gz(body)])
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "2015-01-01 15:00:00 +0000 UTC: Error (no data yet, ioutil readall):",
        );
        s.expect_line(0, "gzip: invalid checksum");
        s.expect_prefix(0, "2015-01-01 15:00:00 +0000 UTC: Recovered ");
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 145 JSONs, found 18 matching, events 18",
        );
        assert_eq!(s.count_prefix(0, "Recovered <archive>"), 0);
        assert_eq!(s.count_prefix(0, "Gave up"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 18);
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn hour_corrupted() {
    let mut body = fs::read(fixture(&format!("gha2db/{H2015}.json.gz"))).unwrap();
    // Flip bits in the middle of the deflate stream: each inflater stops
    // (or notices) at its own point, so only the behaviour is compared.
    for b in body.iter_mut().skip(5000).take(64) {
        *b ^= 0x55;
    }
    let s = check(
        Case::new("corrupted")
            .hour("2015-01-01-15", vec![Archive::gz(body)])
            .no_output_compare()
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "2015-01-01 15:00:00 +0000 UTC: Error (no data yet, ioutil readall):",
        );
        s.expect_prefix(0, "2015-01-01 15:00:00 +0000 UTC: Recovered ");
        s.expect_line(0, "Decompressed <archive>/2015-01-01-15.json.gz");
        assert_eq!(s.count_prefix(0, "Gave up"), 0);
        assert!(s.errors(0).is_empty());
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn retry_recovers() {
    let s = check(
        Case::new("retryok")
            .hour(
                H2015,
                vec![
                    Archive::not_found("2015-01-01-15.json.gz"),
                    fixture_hour(H2015),
                ],
            )
            .env("GHA2DB_HTTP_RETRY", "2")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "2015-01-01 15:00:00 +0000 UTC: No data yet, gzip reader:",
        );
        s.expect_line(0, "Retry(2) 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(
            0,
            "Recovered(2) & decompressed <archive>/2015-01-01-15.json.gz",
        );
        assert_eq!(s.count_prefix(0, "Gave up"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 18);
        assert_eq!(
            s.requests(),
            vec![
                "/2015-01-01-15.json.gz".to_string(),
                "/2015-01-01-15.json.gz".to_string()
            ]
        );
    });
}

#[test]
fn retry_partial_hour() {
    // Missing, then cut twice: the third (last) attempt parses the partial hour.
    let lines = fixture_lines(H2015);
    let s = check(
        Case::new("retrypartial")
            .hour(
                H2015,
                vec![
                    Archive::not_found("2015-01-01-15.json.gz"),
                    Archive::truncated(&lines, 10000),
                    Archive::truncated(&lines, 10000),
                ],
            )
            .env("GHA2DB_HTTP_RETRY", "3")
            .loose("Error(2015-01-01-15): ")
            .compare_jsons()
            .args(&["2015-01-01", "15", "2015-01-01", "15"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Retry(2) 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(0, "Retry(3) 2015-01-01 15:00:00 +0000 UTC");
        assert_eq!(
            s.count_prefix(
                0,
                "2015-01-01 15:00:00 +0000 UTC: No data yet, gzip reader:"
            ),
            1
        );
        assert_eq!(
            s.count_prefix(
                0,
                "2015-01-01 15:00:00 +0000 UTC: Error (no data yet, ioutil readall):"
            ),
            2
        );
        assert!(s.lines(0).iter().any(|l| l
            .starts_with("2015-01-01 15:00:00 +0000 UTC: Recovered ")
            && l.ends_with(" bytes from broken archive after 3 attempt(s), continuing")));
        s.expect_line(
            0,
            "Recovered(3) & decompressed <archive>/2015-01-01-15.json.gz",
        );
        assert_eq!(s.count_prefix(0, "Gave up"), 0);
        assert_eq!(s.requests().len(), 3);
        let n = s.count("select count(*) from gha_events");
        assert!(n > 0 && n < 145, "{n} events");
        assert_eq!(s.count("select count(*) from gha_parsed"), 1);
    });
}

#[test]
fn dead_archive() {
    let s = check(
        Case::new("deadarchive")
            .env("GHA2DB_GHARCHIVE_URL", "http://127.0.0.1:1/")
            .loose("Get \"http://127.0.0.1:1/2015-01-01-15.json.gz\": ")
            .loose("Error: 'Get \"http://127.0.0.1:1/2015-01-01-15.json.gz\": ")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        s.expect_line(0, "2015-01-01 15:00:00 +0000 UTC: Error http.Get:");
        assert_eq!(s.errors(0).len(), 1);
        assert!(s.outs[0]
            .stderr_str()
            .contains("2015-01-01 15:00:00 +0000 UTC: Error http.Get:"));
        assert!(s.requests().is_empty());
    });
}

#[test]
fn archive_hangup() {
    let s = check(
        Case::new("hangup")
            .hour(H2015, vec![Archive::hangup()])
            .loose("Get \"<archive>/2015-01-01-15.json.gz\": ")
            .loose("Error: 'Get \"<archive>/2015-01-01-15.json.gz\": ")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        s.expect_line(0, "2015-01-01 15:00:00 +0000 UTC: Error http.Get:");
        assert_eq!(s.errors(0).len(), 1);
        assert_eq!(s.requests(), vec!["/2015-01-01-15.json.gz".to_string()]);
    });
}

#[test]
fn archive_hangup_retry() {
    let s = check(
        Case::new("hangupretry")
            .hour(H2015, vec![Archive::hangup(), fixture_hour(H2015)])
            .env("GHA2DB_HTTP_RETRY", "2")
            .loose("Get \"<archive>/2015-01-01-15.json.gz\": ")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "2015-01-01 15:00:00 +0000 UTC: Error http.Get:");
        s.expect_line(0, "Retry(2) 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(
            0,
            "Recovered(2) & decompressed <archive>/2015-01-01-15.json.gz",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 18);
    });
}

// ---------------------------------------------------------------------------
// Ranges, skipping, threads, today/now, time zones
// ---------------------------------------------------------------------------

#[test]
fn skip_dates() {
    let s = check(
        Case::new("skipdates")
            .skip_dates("skip_dates:\n  - 2015-01-01T15:00:00Z\n  - 2015-01-01T17:30:00Z\n  - 2016-01-01T00:00:00Z\n")
            .fixture(H2015)
            .args(&["2015-01-01", "14", "2015-01-01", "17", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Working on 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(0, "Skipped 2015-01-01 15:00:00 +0000 UTC");
        s.expect_line(0, "Skipped 2015-01-01 17:00:00 +0000 UTC");
        s.expect_line(0, "Gave up on 2015-01-01 14:00:00 +0000 UTC");
        s.expect_line(0, "Gave up on 2015-01-01 16:00:00 +0000 UTC");
        assert_eq!(
            s.requests(),
            vec![
                "/2015-01-01-14.json.gz".to_string(),
                "/2015-01-01-16.json.gz".to_string()
            ]
        );
        // Skipped hours are marked as parsed, nothing else is written.
        assert_eq!(
            s.column("select dt::text from gha_parsed order by dt"),
            vec![
                "2015-01-01 15:00:00".to_string(),
                "2015-01-01 17:00:00".to_string()
            ]
        );
        assert_eq!(s.count("select count(*) from gha_events"), 0);
    });
}

#[test]
fn skip_dates_bad_yaml() {
    let s = check(
        Case::new("skipbadyaml")
            .skip_dates("skip_dates: [\n")
            .loose("Error: '")
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(2));
        assert_eq!(s.errors(0).len(), 1);
        assert!(s.errors(0)[0].starts_with("Error: 'yaml: "));
        assert!(s.requests().is_empty());
    });
}

#[test]
fn range_single_threaded() {
    let s = check(Case::new("rangest").fixture(H2020).args(&[
        "2020-05-01",
        "9",
        "2020-05-01",
        "11",
        "dotnet",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Using single threaded version");
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2020-05-01 09:00:00 +0000 UTC - 2020-05-01 11:00:00 +0000 UTC dotnet ",
        );
        assert_eq!(s.count_prefix(0, "Working on"), 3);
        assert_eq!(s.count_prefix(0, "Gave up on"), 2);
        assert_eq!(
            s.requests(),
            vec![
                "/2020-05-01-10.json.gz".to_string(),
                "/2020-05-01-11.json.gz".to_string(),
                "/2020-05-01-9.json.gz".to_string()
            ]
        );
        // Hours given up on are not marked as parsed.
        assert_eq!(
            s.column("select dt::text from gha_parsed order by dt"),
            vec!["2020-05-01 10:00:00".to_string()]
        );
    });
}

#[test]
fn range_multi_threaded() {
    let s = check(
        Case::new("rangemt")
            .mt()
            .env("GHA2DB_NCPUS", "4")
            .fixture(H2020)
            .fixture(H2015)
            .args(&["2020-05-01", "8", "2020-05-01", "12", "dotnet,nextcloud"])
            .args(&["2015-01-01", "13", "2015-01-01", "16", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.code(1), Some(0));
        s.expect_line(
            0,
            "gha2db.go: Running (4 CPUs): 2020-05-01 08:00:00 +0000 UTC - 2020-05-01 12:00:00 +0000 UTC dotnet+nextcloud ",
        );
        s.expect_line(0, "Final threads join (processed 2)");
        assert_eq!(s.count_prefix(0, "Working on"), 5);
        assert!(s.count_prefix(0, "1 remain: <hours>") >= 1);
        s.expect_line(1, "Final threads join (processed 1)");
        assert_eq!(s.count_prefix(1, "Working on"), 4);
        assert_eq!(s.requests().len(), 9);
        // Only the hours the archive served are marked as parsed.
        assert_eq!(
            s.column("select dt::text from gha_parsed order by dt"),
            vec![
                "2015-01-01 15:00:00".to_string(),
                "2020-05-01 10:00:00".to_string()
            ]
        );
        assert_eq!(
            s.count("select count(*) from gha_events where dup_repo_name like 'rust-lang/%'"),
            18
        );
    });
}

#[test]
fn single_hour_multi_threaded() {
    let s = check(
        Case::new("mt1")
            .mt()
            .env("GHA2DB_NCPUS", "2")
            .fixture(H2015)
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Final threads join (processed 0)");
        s.expect_line(0, "1 remain: <hours>");
        assert_eq!(s.count("select count(*) from gha_events"), 18);
    });
}

#[test]
fn gc_stats_single_threaded() {
    // Every 24 hours the tools print GC statistics (masked: Go's heap
    // numbers are not reproducible).
    let s = check(
        Case::new("gcst")
            .fixture(H2020)
            .args(&["2020-05-01", "0", "2020-05-02", "1"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count_prefix(0, "Working on"), 26);
        assert_eq!(s.count_prefix(0, "Gave up on"), 25);
        assert_eq!(s.count_prefix(0, "<gc>"), 2);
        assert_eq!(s.requests().len(), 26);
        assert_eq!(s.count("select count(*) from gha_events"), 210);
    });
}

#[test]
fn gc_stats_multi_threaded() {
    let s = check(
        Case::new("gcmt")
            .mt()
            .env("GHA2DB_NCPUS", "3")
            .fixture(H2020)
            .args(&["2020-05-01", "0", "2020-05-02", "1", "aws"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count_prefix(0, "Working on"), 26);
        s.expect_line(0, "Final threads join (processed 24)");
        assert_eq!(s.count_prefix(0, "<gc>"), 2);
        // The loop never leaves more than `threads - 1` hours in flight.
        assert_eq!(s.count_prefix(0, "3 remain: <hours>"), 0);
        assert_eq!(s.count_prefix(0, "2 remain: <hours>"), 1);
        assert_eq!(s.count_prefix(0, "1 remain: <hours>"), 1);
        assert_eq!(s.requests().len(), 26);
    });
}

#[test]
fn today_now() {
    let s = check(
        Case::new("todaynow")
            .args(&["today", "now", "today", "now", "rust-lang"])
            .args(&["TODAY", "NOW", "today", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "gha2db.go: Running (1 CPUs): <now> - <now> rust-lang ");
        s.expect_line(0, "Working on <now>");
        s.expect_line(0, "Gave up on <now>");
        assert_eq!(s.count_prefix(0, "Working on"), 1);
        assert_eq!(s.code(1), Some(0));
        assert!(s.count_prefix(1, "Working on") >= 1);
        assert!(s.requests().iter().all(|r| r == "/<now>.json.gz"));
    });
}

#[test]
fn time_zone_warsaw() {
    // Under a non-UTC zone Go keeps the parsed `+00:00` as a nameless zone.
    let s = check(
        Case::new("tzwarsaw")
            .tz("Europe/Warsaw")
            .fixture(H2015)
            .args(&["2015-01-01", "15", "2015-01-01", "15", "rust-lang"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(
            0,
            "gha2db.go: Running (1 CPUs): 2015-01-01 15:00:00 +0000 +0000 - 2015-01-01 15:00:00 +0000 +0000 rust-lang ",
        );
        s.expect_line(0, "Working on 2015-01-01 15:00:00 +0000 +0000");
        assert_eq!(s.count("select count(*) from gha_events"), 18);
        assert_eq!(
            s.column("select dt::text from gha_parsed"),
            vec!["2015-01-01 15:00:00".to_string()]
        );
    });
}

#[test]
fn time_zone_warsaw_today() {
    let s = check(Case::new("tzwarsawtoday").tz("Europe/Warsaw").args(&[
        "today",
        "0",
        "today",
        "0",
        "rust-lang",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Working on <now>");
        assert_eq!(s.requests().len(), 1);
    });
}

// ---------------------------------------------------------------------------
// Commit roles, affiliations database
// ---------------------------------------------------------------------------

#[test]
fn commit_roles_refresh() {
    let s = check(
        Case::new("roles")
            .fixture(H2020)
            .env("GHA2DB_REFRESH_COMMIT_ROLES", "1")
            .seed(ROLES_SEED)
            .args(&["2020-05-01", "10", "2020-05-01", "10", "nextcloud,dotnet"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_prefix(0, "Processing ");
        s.expect_prefix(0, "Processed ");
        s.expect_prefix(0, "Now updating/inserting ");
        assert_eq!(s.count_prefix(0, "Processing 0 commit roles"), 0);
        assert!(s.count("select count(*) from gha_commits_roles") >= 8);
        assert!(s.count("select count(*) from gha_commits_roles where actor_id = 1001 and actor_login = 'rullzer'") > 0);
        assert!(s.count("select count(*) from gha_commits_roles where actor_id = 1002 and actor_login = 'mario'") > 0);
        assert!(s.count("select count(*) from gha_commits_roles where actor_id = 1003 and actor_login = 'nickvergessen'") > 0);
        assert!(
            s.count(
                "select count(*) from gha_commits_roles where actor_id = 0 and actor_login = ''"
            ) > 0
        );
        assert_eq!(
            s.column("select distinct role from gha_commits_roles order by 1"),
            vec!["Signed-off-by".to_string()]
        );
    });
}

#[test]
fn commit_roles_refresh_hidden() {
    let s = check(
        Case::new("roleshidden")
            .fixture(H2020)
            .env("GHA2DB_REFRESH_COMMIT_ROLES", "1")
            .seed(ROLES_SEED)
            .seed(&format!("insert into gha_actors_emails(actor_id, email) values (1001, 'anon-{USER126_EMAIL_SHA1}')"))
            .hide(&format!("sha1\n{USER126_EMAIL_SHA1}\n{ROELAND_NAME_SHA1}\n{RULLZER_SHA1}\n"))
            .args(&["2020-05-01", "10", "2020-05-01", "10", "nextcloud"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(
            s.count(
                "select count(*) from gha_commits_roles where actor_email = 'user126@example.com'"
            ),
            0
        );
        assert!(s.count(&format!("select count(*) from gha_commits_roles where actor_email = 'anon-{USER126_EMAIL_SHA1}' and actor_name = 'anon-{ROELAND_NAME_SHA1}' and actor_login = 'anon-{RULLZER_SHA1}' and actor_id = 1001")) > 0);
    });
}

#[test]
fn commit_roles_refresh_empty() {
    let s = check(
        Case::new("rolesempty")
            .env("GHA2DB_REFRESH_COMMIT_ROLES", "1")
            .args(&["2015-01-02", "0", "2015-01-01", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_prefix(0, "Processed 0 commits with at least 1 commit role");
        s.expect_line(0, "Now updating/inserting 0 commit roles");
        assert!(s.data()[0].is_empty());
    });
}

#[test]
fn commit_roles_update() {
    let s = check(
        Case::new("rolesupdate")
            .seed(ROLES_SEED)
            .seed("insert into gha_commits_roles(sha, event_id, role, actor_id, actor_login, actor_name, actor_email, dup_repo_id, dup_repo_name, dup_created_at) values
                ('aaaa', 1, 'Signed-off-by', 0, '', 'Roeland Jago Douma', 'user126@example.com', 10, 'nextcloud/server', '2020-05-01 10:00:00'),
                ('bbbb', 2, 'Co-authored-by', null, '', 'Mario Danic', 'nobody@example.com', 10, 'nextcloud/server', '2020-05-01 10:00:00'),
                ('cccc', 3, 'Reviewed-by', 0, '', 'Joas Schilling', 'other@example.com', 10, 'nextcloud/server', '2020-05-01 10:00:00'),
                ('dddd', 4, 'Signed-off-by', 0, '', 'Unknown Person', 'unknown@example.com', 10, 'nextcloud/server', '2020-05-01 10:00:00'),
                ('eeee', 5, 'Signed-off-by', 42, 'known', 'Known Person', 'known@example.com', 10, 'nextcloud/server', '2020-05-01 10:00:00')")
            .args(&["2015-01-02", "0", "2015-01-01", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Processing 4 commit roles using 1 CPUs");
        s.expect_line(0, "Updated 3/4 roles using 1 CPUs");
        assert_eq!(
            s.column("select actor_id::text || ':' || coalesce(actor_login, '<null>') from gha_commits_roles order by sha"),
            vec![
                "1001:rullzer".to_string(),
                "1002:mario".to_string(),
                "1003:nickvergessen".to_string(),
                "0:".to_string(),
                "42:known".to_string()
            ]
        );
    });
}

#[test]
fn commit_roles_update_hidden() {
    let s = check(
        Case::new("rolesupdatehidden")
            .seed(ROLES_SEED)
            .seed(&format!("insert into gha_actors_emails(actor_id, email) values (1001, 'anon-{USER126_EMAIL_SHA1}')"))
            .seed(&format!("insert into gha_commits_roles(sha, event_id, role, actor_id, actor_login, actor_name, actor_email, dup_repo_id, dup_repo_name, dup_created_at) values ('aaaa', 1, 'Signed-off-by', 0, '', 'anon-{ROELAND_NAME_SHA1}', 'anon-{USER126_EMAIL_SHA1}', 10, 'nextcloud/server', '2020-05-01 10:00:00')"))
            .hide(&format!("sha1\n{USER126_EMAIL_SHA1}\n{ROELAND_NAME_SHA1}\n{RULLZER_SHA1}\n"))
            .args(&["2015-01-02", "0", "2015-01-01", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_line(0, "Updated 1/1 roles using 1 CPUs");
        assert_eq!(
            s.column("select actor_id::text || ':' || actor_login from gha_commits_roles"),
            vec![format!("1001:anon-{RULLZER_SHA1}")]
        );
    });
}

#[test]
fn affiliations_db() {
    let s = check(Case::new("affs").affs().fixture(H2015).args(&[
        "2015-01-01",
        "15",
        "2015-01-01",
        "15",
        "rust-lang",
    ]));
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count("select count(*) from gha_events"), 18);
        assert_eq!(s.count("select count(*) from gha_actors"), 0);
        let a = s.affs.as_ref().unwrap();
        let con = a.conn();
        let n = cpg::snapshot(&con, "select count(*) from gha_actors", &[]);
        con.close();
        assert!(n.rows[0][0].parse::<i64>().unwrap() > 5);
    });
}

#[test]
fn affiliations_db_commit_roles() {
    let s = check(
        Case::new("affsroles")
            .affs()
            .seed(ROLES_SEED)
            .affs_seed(ROLES_SEED)
            .fixture(H2020)
            .env("GHA2DB_REFRESH_COMMIT_ROLES", "1")
            .args(&["2020-05-01", "10", "2020-05-01", "10", "nextcloud"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(s.count("select count(*) from gha_commits_roles") >= 8);
        assert!(s.count("select count(*) from gha_commits_roles where actor_id = 1001 and actor_login = 'rullzer'") > 0);
    });
}

// ---------------------------------------------------------------------------
// OpenDigger — the second event source (union with GH Archive)
// ---------------------------------------------------------------------------

/// The hour of most OpenDigger cases: the 2025 fixture hour re-stamped to it.
const OD_DAY: &str = "2026-12-03";
const OD_H: &str = "2026-12-03-12";

/// The 2025 fixture lines with every `2025-11-20T12:` time moved to `stamp`
/// (`YYYY-MM-DDTHH:`).
fn od_lines_at(stamp: &str) -> Vec<String> {
    fixture_lines(H2025)
        .into_iter()
        .map(|l| {
            l.replace(
                "\"created_at\":\"2025-11-20T12:",
                &format!("\"created_at\":\"{stamp}"),
            )
        })
        .collect()
}

/// The 2025 fixture hour as events created in [`OD_H`].
fn od_lines() -> Vec<String> {
    od_lines_at("2026-12-03T12:")
}

fn parsed(lines: &[String]) -> Vec<serde_json::Value> {
    lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Index of the `nth` (0-based) event of this type and payload action.
fn pick(evs: &[serde_json::Value], e_type: &str, action: Option<&str>, nth: usize) -> usize {
    evs.iter()
        .enumerate()
        .filter(|(_, ev)| ev["type"] == e_type && ev["payload"]["action"].as_str() == action)
        .map(|(i, _)| i)
        .nth(nth)
        .unwrap_or_else(|| panic!("no {e_type} {action:?} #{nth} in the fixture"))
}

/// The GitHub id of the event.
fn raw_id(ev: &serde_json::Value) -> i64 {
    ev["id"].as_str().unwrap().parse().unwrap()
}

/// The id the event is stored under after the 2026-09-20 band epoch.
fn banded_id(ev: &serde_json::Value) -> i64 {
    let band = match ev["type"].as_str().unwrap() {
        "PushEvent" | "CreateEvent" | "DeleteEvent" => 2,
        _ => 1,
    };
    raw_id(ev) + band * 1_000_000_000_000
}

/// The line as another event: a new event id and, when given, another payload action.
fn derived(line: &str, new_id: i64, action: Option<(&str, &str)>) -> String {
    let ev: serde_json::Value = serde_json::from_str(line).unwrap();
    let old_id = format!("\"id\":\"{}\"", ev["id"].as_str().unwrap());
    assert_eq!(line.matches(&old_id).count(), 1, "{old_id} in {line}");
    let mut l = line.replace(&old_id, &format!("\"id\":\"{new_id}\""));
    if let Some((from, to)) = action {
        let old = format!("\"action\":\"{from}\"");
        assert_eq!(l.matches(&old).count(), 1, "{old} in {l}");
        l = l.replace(&old, &format!("\"action\":\"{to}\""));
    }
    l
}

/// The line as an event created at `at` (RFC 3339): only the event's own time changes.
fn created_at(line: &str, at: &str) -> String {
    let mut ev: serde_json::Value = serde_json::from_str(line).unwrap();
    ev["created_at"] = serde_json::Value::String(at.to_string());
    serde_json::to_string(&ev).unwrap()
}

/// The OpenDigger hours recorded as processed, oldest first.
fn od_marks(s: &Side) -> Vec<String> {
    s.column("select to_char(dt, 'YYYY-MM-DD HH24') from gha_parsed_opendigger order by dt")
}

fn od_table_exists(s: &Side) -> bool {
    s.count("select count(*) from pg_tables where schemaname = 'public' and tablename = 'gha_parsed_opendigger'") == 1
}

fn od_path(hour: &str) -> String {
    format!("/{hour}.json.gz")
}

#[test]
fn opendigger_union_of_both_archives() {
    // GH Archive delivers 40 of the hour's events and one event OpenDigger
    // lacks, OpenDigger all 191: the database gets every event once. The
    // second run reads both archives again and stores nothing.
    let lines = od_lines();
    assert!(!lines.iter().any(|l| l.contains("4999999999")));
    let mut ga: Vec<String> = lines[..40].to_vec();
    ga.push(derived(&lines[0], 4_999_999_999, None));
    let s = check(
        Case::new("odunion")
            .hour(OD_H, vec![Archive::lines(&ga)])
            .od_hour(OD_H, vec![Archive::lines(&lines)])
            .args(&[OD_DAY, "12", OD_DAY, "12"])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "Parsed: <archive>/2026-12-03-12.json.gz: 41 JSONs, found 41 matching, events 41",
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) to check: 2026-12-03 12 - 2026-12-03 12, 0 before the requested range",
        );
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 191 JSONs, found 191 matching, events 151, already restored 0, too old 0",
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 0 not available, 0 not fetched; 191 JSONs, found 191 matching, events 151, already restored 0, too old 0",
        );
        // the OpenDigger lines come after the GH Archive hour and before the end of the run
        let lines0 = s.lines(0);
        let pos = |prefix: &str| {
            lines0
                .iter()
                .position(|l| l.starts_with(prefix))
                .unwrap_or_else(|| panic!("no {prefix:?} line"))
        };
        assert!(pos("Parsed: ") < pos("OpenDigger: 1 hour(s) to check"));
        assert!(pos("OpenDigger: 1 hour(s) processed") < pos("All done: "));
        assert_eq!(s.count_prefix(0, "event id collision"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 192);
        assert_eq!(
            s.count("select count(*) from gha_events where id = 1004999999999"),
            1
        );
        assert_eq!(
            s.column("select to_char(dt, 'YYYY-MM-DD HH24') from gha_parsed order by dt"),
            vec!["2026-12-03 12"]
        );
        // where OpenDigger ingestion started on this database, then the hour
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
        // an hour of the requested range is read again, nothing is stored twice
        assert_eq!(s.code(1), Some(0));
        s.expect_od(
            1,
            "Parsed: <archive>/2026-12-03-12.json.gz: 41 JSONs, found 41 matching, events 0",
        );
        s.expect_od(
            1,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 191 JSONs, found 191 matching, events 0, already restored 0, too old 0",
        );
        assert_eq!(s.count_prefix(1, "event id collision"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 192);
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
        assert_eq!(s.od_requests(), vec![od_path(OD_H), od_path(OD_H)]);
        assert!(s.errors(0).is_empty() && s.errors(1).is_empty());
    });
}

#[test]
fn opendigger_starts_at_its_first_hour() {
    // A range across 2026-09-06 00:00 UTC: the two earlier hours are GH
    // Archive only, OpenDigger is asked for the first hour it has and the one
    // after (not published here). Events created before the 2026-09-20 id
    // band epoch keep their GitHub ids.
    let lines = od_lines_at("2026-09-06T00:");
    let s = check(
        Case::new("odfirst")
            .od_hour("2026-09-06-0", vec![Archive::lines(&lines)])
            .args(&["2026-09-05", "22", "2026-09-06", "1"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count_prefix(0, "Gave up on "), 4);
        s.expect_od(
            0,
            "OpenDigger: 2 hour(s) to check: 2026-09-06 0 - 2026-09-06 1, 0 before the requested range",
        );
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-09-06-0.json.gz: 191 JSONs, found 191 matching, events 191, already restored 0, too old 0",
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 1 not available, 0 not fetched; 191 JSONs, found 191 matching, events 191, already restored 0, too old 0",
        );
        assert_eq!(
            s.od_requests(),
            vec![od_path("2026-09-06-0"), od_path("2026-09-06-1")]
        );
        assert_eq!(s.requests().len(), 4);
        assert_eq!(od_marks(s), vec!["2026-09-05 23", "2026-09-06 00"]);
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        assert_eq!(
            s.count("select count(*) from gha_events where id >= 1000000000000"),
            0
        );
        assert_eq!(s.count("select count(*) from gha_parsed"), 0);
    });
}

#[test]
fn opendigger_not_used_before_its_first_hour() {
    // A range that ends before OpenDigger's first hour: no request, no table, no line.
    let s = check(
        Case::new("odbefore")
            .od()
            .args(&["2026-09-05", "20", "2026-09-05", "23"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count_prefix(0, "Gave up on "), 4);
        assert!(!s.outs[0].stdout_str().contains("OpenDigger"));
        assert!(s.od_requests().is_empty());
        assert!(!od_table_exists(s));
    });
}

#[test]
fn opendigger_catches_up_from_where_it_left_off() {
    // Hourly-sync shape: the requested hours are never published yet when they
    // are asked for. Run 1 only records where OpenDigger ingestion starts; the
    // next runs ask for later GH Archive hours and still pick up the earlier
    // OpenDigger hours as soon as they are published.
    let lines = od_lines();
    let nf = || Archive::not_found("x");
    let s = check(
        Case::new("odcatchup")
            .od_hour(OD_H, vec![nf(), Archive::lines(&lines[..100])])
            .od_hour(
                "2026-12-03-13",
                vec![nf(), nf(), Archive::lines(&lines[100..])],
            )
            .args(&[OD_DAY, "12", OD_DAY, "13"])
            .args(&[OD_DAY, "14", OD_DAY, "14"])
            .args(&[OD_DAY, "15", OD_DAY, "15"]),
    );
    both(&s, |s| {
        for i in 0..3 {
            assert_eq!(s.code(i), Some(0));
            assert!(s.errors(i).is_empty());
            assert!(!s.outs[i].stdout_str().contains("OpenDigger parsed: <"));
        }
        s.expect_od(
            0,
            "OpenDigger: 2 hour(s) to check: 2026-12-03 12 - 2026-12-03 13, 0 before the requested range",
        );
        s.expect_od(
            0,
            "OpenDigger: 0 hour(s) processed, 2 not available, 0 not fetched; 0 JSONs, found 0 matching, events 0, already restored 0, too old 0",
        );
        // an hour that is not published is not reported one by one
        assert_eq!(s.count_prefix(0, "OpenDigger"), 2);
        s.expect_od(
            1,
            "OpenDigger: 3 hour(s) to check: 2026-12-03 12 - 2026-12-03 14, 2 before the requested range",
        );
        s.expect_od(
            1,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 100 JSONs, found 100 matching, events 100, already restored 0, too old 0",
        );
        s.expect_od(
            1,
            "OpenDigger: 1 hour(s) processed, 2 not available, 0 not fetched; 100 JSONs, found 100 matching, events 100, already restored 0, too old 0",
        );
        s.expect_od(
            2,
            "OpenDigger: 3 hour(s) to check: 2026-12-03 13 - 2026-12-03 15, 2 before the requested range",
        );
        s.expect_od(
            2,
            "OpenDigger parsed: <opendigger>/2026-12-03-13.json.gz: 91 JSONs, found 91 matching, events 91, already restored 0, too old 0",
        );
        s.expect_od(
            2,
            "OpenDigger: 1 hour(s) processed, 2 not available, 0 not fetched; 91 JSONs, found 91 matching, events 91, already restored 0, too old 0",
        );
        assert_eq!(
            od_marks(s),
            vec!["2026-12-03 11", "2026-12-03 12", "2026-12-03 13"]
        );
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        // GH Archive had none of these hours
        assert_eq!(s.count("select count(*) from gha_parsed"), 0);
        let mut want = vec![
            od_path(OD_H),
            od_path(OD_H),
            od_path("2026-12-03-13"),
            od_path("2026-12-03-13"),
            od_path("2026-12-03-13"),
            od_path("2026-12-03-14"),
            od_path("2026-12-03-14"),
            od_path("2026-12-03-15"),
        ];
        want.sort();
        assert_eq!(s.od_requests(), want);
    });
}

#[test]
fn opendigger_gaps_are_checked_again_for_a_week() {
    // The database processed OpenDigger up to 2026-12-03 10:00 with gaps. The
    // gaps of the last 168 hours before that hour are asked for again (one of
    // them is published now), older ones are given up.
    let lines = od_lines();
    let s = check(
        Case::new("odgaps")
            .seed("create table gha_parsed_opendigger(dt timestamp not null, primary key(dt)); insert into gha_parsed_opendigger(dt) values ('2026-11-01 00:00:00'), ('2026-12-03 08:00:00'), ('2026-12-03 10:00:00')")
            .od_hour("2026-12-03-9", vec![Archive::lines(&lines[..10])])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        // 2026-11-26 10:00 .. 2026-12-03 11:00 without the two processed hours, and the requested hour
        s.expect_od(
            0,
            "OpenDigger: 169 hour(s) to check: 2026-11-26 10 - 2026-12-03 12, 168 before the requested range",
        );
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-9.json.gz: 10 JSONs, found 10 matching, events 10, already restored 0, too old 0",
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 168 not available, 0 not fetched; 10 JSONs, found 10 matching, events 10, already restored 0, too old 0",
        );
        let reqs = s.od_requests();
        assert_eq!(reqs.len(), 169);
        assert!(reqs.contains(&od_path("2026-11-26-10")));
        assert!(reqs.contains(&od_path("2026-12-03-11")));
        assert!(reqs.contains(&od_path(OD_H)));
        for not_asked in [
            "2026-11-26-9",
            "2026-11-01-1",
            "2026-12-03-8",
            "2026-12-03-10",
        ] {
            assert!(!reqs.contains(&od_path(not_asked)), "{not_asked}");
        }
        assert_eq!(
            od_marks(s),
            vec![
                "2026-11-01 00",
                "2026-12-03 08",
                "2026-12-03 09",
                "2026-12-03 10"
            ]
        );
        assert_eq!(s.count("select count(*) from gha_events"), 10);
    });
}

#[test]
fn opendigger_age_guard() {
    // An OpenDigger file holds the events observed in its hour. An event
    // created up to 168 hours before the hour of the file is stored (pushes
    // arrive days late), an older one is not (GitHub stamps some events with
    // a creation time months back). Debug lines included, under a non-UTC
    // zone: OpenDigger hours print as plain UTC in both languages.
    let lines = od_lines();
    let evs = parsed(&lines);
    let hour_od: Vec<String> = vec![
        lines[0].clone(),
        created_at(&lines[1], "2026-11-26T12:00:00Z"),
        created_at(&lines[2], "2026-11-26T11:59:59Z"),
        created_at(&lines[3], "2026-06-02T10:00:00Z"),
        created_at(&lines[4], "2026-12-01T07:00:00Z"),
    ];
    let s = check(
        Case::new("odage")
            .tz("Europe/Warsaw")
            .env("GHA2DB_DEBUG", "1")
            .od_hour(OD_H, vec![Archive::lines(&hour_od)])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 5 JSONs, found 5 matching, events 3, already restored 0, too old 2",
        );
        s.expect_od(
            0,
            &format!(
                "OpenDigger: '2026-12-03 12:00:00 +0000 UTC' event: {} created 2026-11-26 11:59:59: too old, not stored",
                raw_id(&evs[2])
            ),
        );
        s.expect_od(
            0,
            &format!(
                "OpenDigger: '2026-12-03 12:00:00 +0000 UTC' event: {} created 2026-06-02 10:00:00: too old, not stored",
                raw_id(&evs[3])
            ),
        );
        s.expect_od(
            0,
            &format!(
                "Processed: '2026-12-03 12:00:00 +0000 UTC' event: {}",
                raw_id(&evs[0])
            ),
        );
        assert_eq!(s.count("select count(*) from gha_events"), 3);
        for (i, stored) in [(0, 1), (1, 1), (2, 0), (3, 0), (4, 1)] {
            assert_eq!(
                s.count(&format!(
                    "select count(*) from gha_events where id % 1000000000000 = {}",
                    raw_id(&evs[i])
                )),
                stored,
                "event #{i}"
            );
        }
        assert_eq!(
            s.count("select count(*) from gha_events where created_at = '2026-11-26 12:00:00'"),
            1
        );
        // not published is a debug line
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
    });
}

#[test]
fn opendigger_multi_threaded() {
    // Three OpenDigger hours in parallel (no GH Archive data for them).
    let lines = od_lines();
    let s = check(
        Case::new("odmt")
            .mt()
            .od_hour(OD_H, vec![Archive::lines(&lines[..60])])
            .od_hour("2026-12-03-13", vec![Archive::lines(&lines[60..130])])
            .od_hour("2026-12-03-14", vec![Archive::lines(&lines[130..])])
            .args(&[OD_DAY, "12", OD_DAY, "15"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "OpenDigger: 4 hour(s) to check: 2026-12-03 12 - 2026-12-03 15, 0 before the requested range",
        );
        s.expect_od(
            0,
            "OpenDigger: 3 hour(s) processed, 1 not available, 0 not fetched; 191 JSONs, found 191 matching, events 191, already restored 0, too old 0",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        assert_eq!(
            od_marks(s),
            vec![
                "2026-12-03 11",
                "2026-12-03 12",
                "2026-12-03 13",
                "2026-12-03 14"
            ]
        );
        assert_eq!(s.od_requests().len(), 4);
    });
}

#[test]
fn opendigger_hours_that_cannot_be_read() {
    // A dropped connection, a truncated file, server answers other than 404, a
    // body that is not gzip and an empty body: reported, never fatal, nothing
    // of such an hour is stored and it is not recorded, so the next run asks
    // for it again. (The dropped connection is the first request of each run:
    // Go's HTTP transport repeats a request by itself when a reused connection
    // turns out to be dead, which would show as one more request in the log.)
    let lines = od_lines();
    let s = check(
        Case::new("odbroken")
            .od_hour(OD_H, vec![Archive::hangup()])
            .od_hour("2026-12-03-13", vec![Archive::truncated(&lines, 20000)])
            .od_hour(
                "2026-12-03-14",
                vec![Archive::raw(503, "text/plain", "unavailable")],
            )
            .od_hour(
                "2026-12-03-15",
                vec![Archive::raw(200, "application/gzip", "this is not gzip")],
            )
            .od_hour("2026-12-03-16", vec![Archive::empty()])
            .od_hour("2026-12-03-17", vec![Archive::lines(&lines[..20])])
            .od_hour(
                "2026-12-03-18",
                vec![Archive::raw(403, "text/plain", "forbidden")],
            )
            .args(&[OD_DAY, "12", OD_DAY, "18"])
            .args(&[OD_DAY, "19", OD_DAY, "19"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(s.errors(0).is_empty());
        for (hour, reason) in [
            ("12", "request not completed"),
            ("13", "broken stream"),
            ("14", "HTTP status 503"),
            ("15", "broken stream"),
            ("16", "broken stream"),
            ("18", "HTTP status 403"),
        ] {
            s.expect_od(
                0,
                &format!(
                    "OpenDigger: <opendigger>/2026-12-03-{hour}.json.gz: attempt 1 of 1: {reason}"
                ),
            );
            s.expect_od(
                0,
                &format!(
                    "OpenDigger: <opendigger>/2026-12-03-{hour}.json.gz: not fetched, the hour stays pending"
                ),
            );
        }
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-17.json.gz: 20 JSONs, found 20 matching, events 20, already restored 0, too old 0",
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 0 not available, 6 not fetched; 20 JSONs, found 20 matching, events 20, already restored 0, too old 0",
        );
        // nothing of the truncated hour was stored
        assert_eq!(s.count("select count(*) from gha_events"), 20);
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 17"]);
        // no word the log scanners flag: these hours are simply read later
        for l in s.outs[0]
            .stdout_str()
            .lines()
            .filter(|l| l.contains("OpenDigger"))
        {
            let low = l.to_lowercase();
            for word in ["error", "warning", "fail", "panic", "fatal"] {
                assert!(!low.contains(word), "{l}");
            }
        }
        // the next run asks for the six hours again (and for its own hour)
        assert_eq!(s.code(1), Some(0));
        s.expect_od(
            1,
            "OpenDigger: 7 hour(s) to check: 2026-12-03 12 - 2026-12-03 19, 6 before the requested range",
        );
        s.expect_od(
            1,
            "OpenDigger: 0 hour(s) processed, 1 not available, 6 not fetched; 0 JSONs, found 0 matching, events 0, already restored 0, too old 0",
        );
        let reqs = s.od_requests();
        assert_eq!(reqs.len(), 14);
        assert_eq!(
            reqs.iter()
                .filter(|r| **r == od_path("2026-12-03-17"))
                .count(),
            1
        );
        assert_eq!(reqs.iter().filter(|r| **r == od_path(OD_H)).count(), 2);
    });
}

#[test]
fn opendigger_skipped() {
    // GHA2DB_SKIP_OPENDIGGER: GH Archive only, as before.
    let lines = od_lines();
    let s = check(
        Case::new("odskip")
            .hour(OD_H, vec![Archive::lines(&lines[..40])])
            .od_hour(OD_H, vec![Archive::lines(&lines)])
            .env("GHA2DB_SKIP_OPENDIGGER", "1")
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(!s.outs[0].stdout_str().contains("OpenDigger"));
        assert!(s.od_requests().is_empty());
        assert!(!od_table_exists(s));
        assert_eq!(s.count("select count(*) from gha_events"), 40);
    });
}

#[test]
fn opendigger_damaged_lines() {
    // Damaged lines are handled like on the GH Archive path: two events glued
    // with NUL bytes are both recovered, a cut event is reported and skipped,
    // an empty line is not counted.
    let lines = od_lines();
    let mut body: Vec<u8> = Vec::new();
    body.extend_from_slice(lines[0].as_bytes());
    body.extend(std::iter::repeat_n(0u8, 9));
    body.extend_from_slice(lines[1].as_bytes());
    body.push(b'\n');
    body.extend_from_slice(&lines[2].as_bytes()[..lines[2].len() / 2]);
    body.extend_from_slice(b"\n\n");
    body.extend_from_slice(lines[3].as_bytes());
    let s = check(
        Case::new("oddamaged")
            .od_hour(OD_H, vec![Archive::gz(gzip(&body))])
            .loose("Error(<now>): ")
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 3 JSONs, found 3 matching, events 3, already restored 0, too old 0",
        );
        s.expect_od(
            0,
            "Recovered <opendigger>/2026-12-03-12.json.gz: 1 broken JSON chunk(s) skipped, 2 event(s) recovered",
        );
        assert_eq!(s.count_prefix(0, "Error("), 1);
        assert_eq!(s.count("select count(*) from gha_events"), 3);
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
    });
}

/// The artificial event a ghapi2db restore pass stores the activity of this
/// native event under (id, closing: the time must match too) — the rule of
/// `eventid::artificial_twin_id`, written out again for the test.
fn twin_of(ev: &serde_json::Value) -> Option<(i64, bool)> {
    const A: i64 = 281_474_976_710_656;
    let p = &ev["payload"];
    let action = p["action"].as_str().unwrap_or("");
    let id = |key: &str| p[key]["id"].as_i64().unwrap();
    match (ev["type"].as_str().unwrap(), action) {
        ("IssueCommentEvent", "created") => Some((A + 4_000_000_000_000 + id("comment"), false)),
        ("PullRequestReviewCommentEvent", "created") => {
            Some((A + 8_000_000_000_000 + id("comment"), false))
        }
        ("CommitCommentEvent", "created") => Some((A + 12_000_000_000_000 + id("comment"), false)),
        ("PullRequestReviewEvent", "created") => {
            Some((A + 16_000_000_000_000 + id("review"), false))
        }
        ("ForkEvent", _) => Some((A + 20_000_000_000_000 + id("forkee"), false)),
        ("ReleaseEvent", "published") => Some((A + 24_000_000_000_000 + id("release"), false)),
        ("IssuesEvent", "opened") => Some((A + 28_000_000_000_000 + 2 * id("issue"), false)),
        ("IssuesEvent", "closed") => Some((A + 28_000_000_000_000 + 2 * id("issue") + 1, true)),
        ("PullRequestEvent", "opened") => {
            Some((A + 32_000_000_000_000 + 2 * id("pull_request"), false))
        }
        ("PullRequestEvent", "closed" | "merged") => {
            Some((A + 32_000_000_000_000 + 2 * id("pull_request") + 1, true))
        }
        _ => None,
    }
}

/// Seed row of a restored (artificial) event.
fn restored_event(id: i64, e_type: &str, at: &str) -> String {
    format!(
        "insert into gha_events(id, type, actor_id, repo_id, created_at, dup_actor_login, dup_repo_name) values ({id}, '{e_type}', 1, 2, '{at}', 'restorer', 'org/repo')"
    )
}

#[test]
fn opendigger_restored_twins_are_not_stored_again() {
    // Four sources: GH Archive, OpenDigger, the GitHub API (ghapi2db) and git
    // (get_repos). OpenDigger delivers an event an hour to days after it
    // happened; by then a restore pass may have stored the same activity as
    // an artificial event (deterministic id: class base + object id) or, for
    // a push, as a restored push holding its head commit. Such a native event
    // is not stored again; every other event is.
    let mut lines = od_lines();
    let base = parsed(&lines);
    let i_ic = pick(&base, "IssueCommentEvent", Some("created"), 0);
    let i_ic2 = pick(&base, "IssueCommentEvent", Some("created"), 1);
    let i_rc = pick(&base, "PullRequestReviewCommentEvent", Some("created"), 0);
    let i_cc = pick(&base, "CommitCommentEvent", Some("created"), 0);
    let i_rv = pick(&base, "PullRequestReviewEvent", Some("created"), 0);
    let i_rv_upd = pick(&base, "PullRequestReviewEvent", Some("updated"), 0);
    let i_rv_dis = pick(&base, "PullRequestReviewEvent", Some("dismissed"), 0);
    let i_fk = pick(&base, "ForkEvent", Some("forked"), 0);
    let i_fk2 = pick(&base, "ForkEvent", Some("forked"), 1);
    let i_rl = pick(&base, "ReleaseEvent", Some("published"), 0);
    let i_io = pick(&base, "IssuesEvent", Some("opened"), 0);
    let i_icl = pick(&base, "IssuesEvent", Some("closed"), 0);
    let i_icl2 = pick(&base, "IssuesEvent", Some("closed"), 1);
    let i_po = pick(&base, "PullRequestEvent", Some("opened"), 0);
    let i_po2 = pick(&base, "PullRequestEvent", Some("opened"), 1);
    let i_po3 = pick(&base, "PullRequestEvent", Some("opened"), 2);
    let i_pu = pick(&base, "PushEvent", None, 0);
    let i_pu2 = pick(&base, "PushEvent", None, 1);
    // three more events: a merge and a closing of two pull requests, a reopening of the closed issue
    for id in [4_999_000_001i64, 4_999_000_002, 4_999_000_003] {
        assert!(!lines.iter().any(|l| l.contains(&id.to_string())));
    }
    lines.push(derived(
        &lines[i_po2],
        4_999_000_001,
        Some(("opened", "merged")),
    ));
    lines.push(derived(
        &lines[i_po3],
        4_999_000_002,
        Some(("opened", "closed")),
    ));
    lines.push(derived(
        &lines[i_icl],
        4_999_000_003,
        Some(("closed", "reopened")),
    ));
    let evs = parsed(&lines);
    let (i_merged, i_closed, i_reopened) = (evs.len() - 3, evs.len() - 2, evs.len() - 1);

    // the restored events the database already holds: (artificial id, type, time)
    let time_of = |i: usize| -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(evs[i]["created_at"].as_str().unwrap())
            .unwrap()
            .with_timezone(&chrono::Utc)
    };
    let sql_time = |t: chrono::DateTime<chrono::Utc>| t.format("%Y-%m-%d %H:%M:%S").to_string();
    let mut seeded: BTreeMap<i64, chrono::DateTime<chrono::Utc>> = BTreeMap::new();
    let mut seed: Vec<String> = Vec::new();
    let mut restore = |i: usize, shift_seconds: i64| {
        let (id, _) = twin_of(&evs[i]).unwrap();
        let at = time_of(i) + chrono::Duration::seconds(shift_seconds);
        seeded.insert(id, at);
        seed.push(restored_event(
            id,
            evs[i]["type"].as_str().unwrap(),
            &sql_time(at),
        ));
    };
    // the object's own time is what a restore pass stores; these are not timed
    for i in [i_ic, i_rc, i_cc, i_rv, i_fk, i_fk2, i_rl, i_io, i_po] {
        restore(i, -2);
    }
    // closings: the same closure (seconds apart) and another closure of the same object (an hour apart)
    restore(i_icl, -8);
    restore(i_icl2, -3600);
    restore(i_merged, 215);
    restore(i_closed, 3600);
    // the reviews of the `updated` and `dismissed` events were restored too (as `created`)
    for i in [i_rv_upd, i_rv_dis] {
        let id = 281_474_976_710_656
            + 16_000_000_000_000
            + evs[i]["payload"]["review"]["id"].as_i64().unwrap();
        seeded.entry(id).or_insert_with(|| {
            seed.push(restored_event(
                id,
                "PullRequestReviewEvent",
                "2026-12-03 11:00:00",
            ));
            time_of(i)
        });
    }
    // a push restored by get_repos: its head commit under a negative event id
    let head = evs[i_pu]["payload"]["head"].as_str().unwrap().to_string();
    seed.push(restored_event(-5001, "PushEvent", "2026-12-03 12:00:00"));
    seed.push(format!(
        "insert into gha_commits(sha, event_id, author_name, message, is_distinct, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at) values ('{head}', -5001, 'a', 'm', true, 1, 'restorer', 2, 'org/repo', 'PushEvent', '2026-12-03 12:00:00')"
    ));
    let n_seeded = seed
        .iter()
        .filter(|s| s.contains("into gha_events"))
        .count() as i64;

    // what the rule says about every OpenDigger event of the hour
    let is_restored = |ev: &serde_json::Value| -> bool {
        if ev["type"] == "PushEvent" {
            return ev["payload"]["head"].as_str() == Some(head.as_str());
        }
        match twin_of(ev) {
            None => false,
            Some((id, timed)) => match seeded.get(&id) {
                None => false,
                Some(at) => {
                    let t =
                        chrono::DateTime::parse_from_rfc3339(ev["created_at"].as_str().unwrap())
                            .unwrap()
                            .with_timezone(&chrono::Utc);
                    !timed || (t - *at).num_seconds().abs() <= 300
                }
            },
        }
    };
    let restored: Vec<usize> = (0..evs.len()).filter(|&i| is_restored(&evs[i])).collect();
    let mut want_restored = vec![
        i_ic, i_rc, i_cc, i_rv, i_fk, i_fk2, i_rl, i_io, i_icl, i_po, i_pu, i_merged,
    ];
    // the submissions of the two reviews restored above are in the hour as well
    for i in [i_rv_upd, i_rv_dis] {
        let review = &evs[i]["payload"]["review"]["id"];
        want_restored.extend((0..evs.len()).filter(|&j| {
            evs[j]["type"] == "PullRequestReviewEvent"
                && evs[j]["payload"]["action"] == "created"
                && evs[j]["payload"]["review"]["id"] == *review
        }));
    }
    want_restored.sort();
    want_restored.dedup();
    assert!(want_restored.len() >= 12);
    assert_eq!(
        restored, want_restored,
        "the fixture events the rule applies to"
    );
    let n = evs.len() as i64;
    let n_restored = restored.len() as i64;

    // GH Archive delivers one of the restored forks itself: that pass is unchanged, it stores the event
    let mut case = Case::new("odtwins")
        .hour(OD_H, vec![Archive::lines(&[lines[i_fk2].clone()])])
        .od_hour(OD_H, vec![Archive::lines(&lines)])
        .env("GHA2DB_DEBUG", "1")
        .args(&[OD_DAY, "12", OD_DAY, "12"])
        .args(&[OD_DAY, "12", OD_DAY, "12"]);
    for sql in &seed {
        case = case.seed(sql);
    }
    let s = check(case);
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "Parsed: <archive>/2026-12-03-12.json.gz: 1 JSONs, found 1 matching, events 1",
        );
        s.expect_od(
            0,
            &format!(
                "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: {n} JSONs, found {n} matching, events {}, already restored {n_restored}, too old 0",
                n - n_restored
            ),
        );
        // the restored events, the fork GH Archive delivered and every other OpenDigger event
        assert_eq!(
            s.count("select count(*) from gha_events"),
            n_seeded + 1 + n - n_restored
        );
        for &i in &restored {
            let stored = i64::from(i == i_fk2);
            assert_eq!(
                s.count(&format!(
                    "select count(*) from gha_events where id = {}",
                    banded_id(&evs[i])
                )),
                stored,
                "event #{i} {} {}",
                evs[i]["type"],
                evs[i]["payload"]["action"]
            );
            s.expect_od(
                0,
                &format!(
                    "OpenDigger: '2026-12-03 12:00:00 +0000 UTC' event: {}: already restored, not stored",
                    raw_id(&evs[i])
                ),
            );
        }
        // other activities of the same objects and events without a restored twin are stored
        for i in [
            i_ic2, i_rv_upd, i_rv_dis, i_icl2, i_po2, i_po3, i_pu2, i_closed, i_reopened,
        ] {
            assert_eq!(
                s.count(&format!(
                    "select count(*) from gha_events where id = {}",
                    banded_id(&evs[i])
                )),
                1,
                "event #{i} {} {}",
                evs[i]["type"],
                evs[i]["payload"]["action"]
            );
        }
        // one comment row per restored comment: nothing was added under a second event
        let comment = evs[i_ic]["payload"]["comment"]["id"].as_i64().unwrap();
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_comments where id = {comment}"
            )),
            0
        );
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_commits where sha = '{head}'"
            )),
            1
        );
        assert_eq!(s.count_prefix(0, "event id collision"), 0);
        // the second run changes nothing
        assert_eq!(s.code(1), Some(0));
        s.expect_od(
            1,
            &format!(
                "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: {n} JSONs, found {n} matching, events 0, already restored {n_restored}, too old 0"
            ),
        );
        assert_eq!(
            s.count("select count(*) from gha_events"),
            n_seeded + 1 + n - n_restored
        );
    });
}

/// The targeted postprocess scripts (`util_sql/postprocess_*_ids.sql`) for the working directory.
fn with_postprocess_scripts(mut case: Case) -> Case {
    for script in [
        "postprocess_texts_ids.sql",
        "postprocess_labels_ids.sql",
        "postprocess_issues_prs_ids.sql",
    ] {
        let content = fs::read(fixture(&format!("get_repos/util_sql/{script}"))).unwrap();
        case = case.file(&format!("util_sql/{script}"), &content);
    }
    case
}

#[test]
fn opendigger_stored_events_get_the_targeted_postprocess() {
    // OpenDigger delivers events late, the regular postprocess of the
    // structure tool links only issues and pull requests with ids above the
    // ones it linked before: the events the pass stored get the targeted
    // postprocess (texts, labels, issue to pull request links), once, at the
    // end of the pass. A run that stores nothing does not run it.
    let lines = od_lines();
    let s = check(
        with_postprocess_scripts(Case::new("odpost"))
            .seed("insert into gha_texts(event_id, body, created_at, actor_id, actor_login, repo_id, repo_name, type) values (1, 'an older text', '2025-01-01 00:00:00', 1, 'someone', 2, 'some/repo', 'IssueCommentEvent')")
            .hour(OD_H, vec![Archive::lines(&lines[..40])])
            .od_hour(OD_H, vec![Archive::lines(&lines)])
            .args(&[OD_DAY, "12", OD_DAY, "12"])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 0 not available, 0 not fetched; 191 JSONs, found 191 matching, events 151, already restored 0, too old 0",
        );
        // only the events OpenDigger added, after the summary
        s.expect_od(
            0,
            "targeted postprocess executed for 151 restored event id(s)",
        );
        let lines0 = s.lines(0);
        let pos = |prefix: &str| lines0.iter().position(|l| l.starts_with(prefix)).unwrap();
        assert!(pos("OpenDigger: 1 hour(s) processed") < pos("targeted postprocess executed"));
        assert!(pos("targeted postprocess executed") < pos("All done: "));
        // the texts of the stored comments, issues, pull requests and reviews are there
        let texts = s.count("select count(*) from gha_texts where event_id >= 1000000000000");
        assert!(texts > 20, "{texts} texts");
        // GH Archive events are left to the regular postprocess, as before
        let ga_ids: Vec<String> = parsed(&lines[..40])
            .iter()
            .map(|ev| banded_id(ev).to_string())
            .collect();
        assert_eq!(
            s.count(&format!(
                "select count(*) from gha_texts where event_id in ({})",
                ga_ids.join(", ")
            )),
            0
        );
        assert_eq!(s.code(1), Some(0));
        assert!(!s.outs[1].stdout_str().contains("targeted postprocess"));
        assert_eq!(
            s.count("select count(*) from gha_texts where event_id >= 1000000000000"),
            texts
        );
    });
}

#[test]
fn opendigger_postprocess_waits_for_the_first_structure_run() {
    // Provisioning: the generated tables are still empty, the full rebuild of
    // the structure tool comes later - the targeted postprocess says so.
    let lines = od_lines();
    let s = check(
        with_postprocess_scripts(Case::new("odpostempty"))
            .od_hour(OD_H, vec![Archive::lines(&lines[..30])])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "targeted postprocess skipped: gha_texts is empty, full structure rebuild pending",
        );
        assert_eq!(s.count("select count(*) from gha_texts"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 30);
    });
}

#[test]
fn opendigger_postprocess_needs_its_scripts() {
    // No `util_sql/postprocess_*_ids.sql` next to the tool: said once, the
    // events are stored and the hour is recorded all the same.
    let lines = od_lines();
    let s = check(
        Case::new("odpostnone")
            .od_hour(OD_H, vec![Archive::lines(&lines[..30])])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        s.expect_od(
            0,
            "OpenDigger: targeted postprocess not run for 30 event(s): util_sql/postprocess_texts_ids.sql is not available",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 30);
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
    });
}

#[test]
fn opendigger_needs_database_output() {
    // GHA2DB_NODB (JSON files only): the union is a database matter, OpenDigger is not read.
    let lines = od_lines();
    let s = check(
        Case::new("odnodb")
            .hour(OD_H, vec![Archive::lines(&lines[..5])])
            .od_hour(OD_H, vec![Archive::lines(&lines)])
            .env("GHA2DB_JSON", "1")
            .env("GHA2DB_NODB", "1")
            .compare_jsons()
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(!s.outs[0].stdout_str().contains("OpenDigger"));
        assert!(s.od_requests().is_empty());
        assert_eq!(s.jsons().len(), 5);
        assert!(s.data()[0].is_empty());
    });
}

#[test]
fn opendigger_same_events_in_parallel_hours() {
    // Real OpenDigger files do not repeat an event, but the pass must not stop
    // a run if they ever do: four hour files with the same 191 events are read
    // in parallel - every event is stored once, by whichever hour gets to it
    // first (so the per hour counts are not compared), and nothing fails.
    let lines = od_lines();
    let s = check(
        Case::new("odsame")
            .mt()
            .loose("OpenDigger parsed: ")
            .od_hour(OD_H, vec![Archive::lines(&lines)])
            .od_hour("2026-12-03-13", vec![Archive::lines(&lines)])
            .od_hour("2026-12-03-14", vec![Archive::lines(&lines)])
            .od_hour("2026-12-03-15", vec![Archive::lines(&lines)])
            .args(&[OD_DAY, "12", OD_DAY, "15"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0), "{}", s.outs[0].stderr_str());
        assert!(s.errors(0).is_empty());
        s.expect_od(
            0,
            "OpenDigger: 4 hour(s) processed, 0 not available, 0 not fetched; 764 JSONs, found 764 matching, events 191, already restored 0, too old 0",
        );
        assert_eq!(s.count_prefix(0, "event id collision"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        assert_eq!(s.count("select count(*) from gha_payloads"), 191);
        assert_eq!(
            od_marks(s),
            vec![
                "2026-12-03 11",
                "2026-12-03 12",
                "2026-12-03 13",
                "2026-12-03 14",
                "2026-12-03 15"
            ]
        );
    });
}

#[test]
fn opendigger_retry_recovers() {
    // GHA2DB_HTTP_RETRY=2. A download cut by the far side (seen with the real
    // host) is read again from its start by the second attempt: nothing of the
    // cut attempt is stored, the hour is recorded once. An hour whose attempts
    // all end the same way stays pending. The two hours are read in parallel
    // (the wait before a second attempt is random, up to 20 seconds).
    let lines = od_lines();
    let s = check(
        Case::new("odretry")
            .mt()
            .od_hour(
                OD_H,
                vec![Archive::truncated(&lines, 20000), Archive::lines(&lines)],
            )
            .od_hour(
                "2026-12-03-13",
                vec![Archive::raw(503, "text/plain", "unavailable")],
            )
            .env("GHA2DB_HTTP_RETRY", "2")
            .args(&[OD_DAY, "12", OD_DAY, "13"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(s.errors(0).is_empty());
        s.expect_od(
            0,
            "OpenDigger: <opendigger>/2026-12-03-12.json.gz: attempt 1 of 2: broken stream",
        );
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 191 JSONs, found 191 matching, events 191, already restored 0, too old 0",
        );
        assert!(!s.has_line(
            0,
            "OpenDigger: <opendigger>/2026-12-03-12.json.gz: not fetched, the hour stays pending"
        ));
        for attempt in 1..=2 {
            s.expect_od(
                0,
                &format!(
                    "OpenDigger: <opendigger>/2026-12-03-13.json.gz: attempt {attempt} of 2: HTTP status 503"
                ),
            );
        }
        s.expect_od(
            0,
            "OpenDigger: <opendigger>/2026-12-03-13.json.gz: not fetched, the hour stays pending",
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 0 not available, 1 not fetched; 191 JSONs, found 191 matching, events 191, already restored 0, too old 0",
        );
        assert_eq!(s.count_prefix(0, "event id collision"), 0);
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
        assert_eq!(
            s.od_requests(),
            vec![
                od_path(OD_H),
                od_path(OD_H),
                od_path("2026-12-03-13"),
                od_path("2026-12-03-13")
            ]
        );
    });
}

#[test]
fn opendigger_time_limits() {
    // An OpenDigger hour is hundreds of MB: with GHA2DB_HTTP_TIMEOUT=1 its
    // answer has to start within a minute (the GH Archive limit) and the whole
    // file has five. Two hours, read in parallel by each binary (about 62
    // seconds each): the first one starts at once and takes 62 seconds - more
    // than the limit for the start of the answer - and is read to its end; the
    // second one does not answer for 90 seconds: it is given up after the
    // minute and stays pending. (A file that does not finish within its own
    // limit needs five minutes here: the unit tests of both binaries cover it
    // with the same cases and short limits.) Both binaries use the same slow
    // server, so its URL is the same in their output.
    let lines = od_lines();
    let body = gzip_lines(&lines[..30]);
    let srv = SlowArchive::start();
    srv.hour(
        OD_H,
        Slow::split(body.clone(), body.len() / 2, Duration::from_secs(62)),
    );
    srv.hour(
        "2026-12-03-13",
        Slow::silent(body.clone(), Duration::from_secs(90)),
    );
    let url = leak(srv.base_url());
    let began = Instant::now();
    let s = check(
        Case::new("odlimits")
            .mt()
            .od()
            .env("GHA2DB_OPENDIGGER_URL", url)
            .env("GHA2DB_HTTP_TIMEOUT", "1")
            .args(&[OD_DAY, "12", OD_DAY, "13"]),
    );
    let took = began.elapsed();
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert!(s.errors(0).is_empty());
        s.expect_od(
            0,
            "OpenDigger: 2 hour(s) to check: 2026-12-03 12 - 2026-12-03 13, 0 before the requested range",
        );
        s.expect_od(
            0,
            &format!(
                "OpenDigger parsed: {url}2026-12-03-12.json.gz: 30 JSONs, found 30 matching, events 30, already restored 0, too old 0"
            ),
        );
        s.expect_od(
            0,
            &format!(
                "OpenDigger: {url}2026-12-03-13.json.gz: attempt 1 of 1: request not completed"
            ),
        );
        s.expect_od(
            0,
            &format!("OpenDigger: {url}2026-12-03-13.json.gz: not fetched, the hour stays pending"),
        );
        s.expect_od(
            0,
            "OpenDigger: 1 hour(s) processed, 0 not available, 1 not fetched; 30 JSONs, found 30 matching, events 30, already restored 0, too old 0",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 30);
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
        // the fake OpenDigger of the harness was not asked for anything
        assert!(s.od_requests().is_empty());
    });
    if s.is_some() {
        // each binary asked for each hour once and waited for the slow file
        assert_eq!(
            srv.sorted_requests(),
            vec![
                od_path(OD_H),
                od_path(OD_H),
                od_path("2026-12-03-13"),
                od_path("2026-12-03-13")
            ]
        );
        assert!(took >= Duration::from_secs(124), "{took:?}");
    }
}

// ---------------------------------------------------------------------------
// SHA-256 git repositories: 64 character commit ids
// ---------------------------------------------------------------------------

static SHA1_ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b[0-9a-f]{40}\b").unwrap());

/// The events as a SHA-256 git repository sends them: every 40 hex character
/// commit id becomes a 64 character one.
fn sha256_lines(lines: Vec<String>) -> Vec<String> {
    lines
        .into_iter()
        .map(|l| {
            SHA1_ID
                .replace_all(&l, |c: &regex::Captures| {
                    format!("{}{}", &c[0], &c[0][..24])
                })
                .into_owned()
        })
        .collect()
}

/// `table.column=type` of the commit id columns that are not `varchar(64)`.
fn not_wide_commit_ids(s: &Side) -> Vec<String> {
    let con = s.db.conn();
    let v = cpg::not_wide_commit_ids(&con);
    con.close();
    v
}

/// `column: stored ids, shortest, longest` of the commit id columns that hold ids.
fn stored_commit_ids(s: &Side) -> Vec<String> {
    let con = s.db.conn();
    let v = cpg::stored_commit_ids(&con);
    con.close();
    v
}

#[test]
fn sha256_commit_ids_widen_a_database_created_before() {
    // Production, 2026-12-08: a repository with SHA-256 object ids sent 64 character commit ids
    // and every insert failed with "value too long for type character varying(40)". A database
    // with the old columns is widened before the first hour is written; three hours (2015 with
    // commits and pull requests, 2020 with commit trailers, 2025 with reviews) fill every commit
    // id column gha2db writes with 64 character ids.
    let s = check(
        Case::new("sha256old")
            .seed(NARROW_COMMIT_IDS)
            .seed(ROLES_SEED)
            .hour(
                H2015,
                vec![Archive::lines(&sha256_lines(fixture_lines(H2015)))],
            )
            .hour(
                H2020,
                vec![Archive::lines(&sha256_lines(fixture_lines(H2020)))],
            )
            .hour(
                H2025,
                vec![Archive::lines(&sha256_lines(fixture_lines(H2025)))],
            )
            .args(&["2015-01-01", "15", "2015-01-01", "15"])
            .args(&["2020-05-01", "10", "2020-05-01", "10"])
            .args(&["2025-11-20", "12", "2025-11-20", "12"]),
    );
    both(&s, |s| {
        for run in 0..3 {
            assert_eq!(s.code(run), Some(0), "run #{run}");
            assert!(s.errors(run).is_empty(), "run #{run}");
        }
        // the first run widens every table once, before any hour is read
        let lines = s.lines(0);
        let first = lines
            .iter()
            .position(|l| l == WIDENED_COMMIT_IDS[0])
            .unwrap_or_else(|| panic!("no widening line in {lines:#?}"));
        assert_eq!(
            lines[first..first + WIDENED_COMMIT_IDS.len()],
            WIDENED_COMMIT_IDS.map(String::from),
            "{lines:#?}"
        );
        assert!(lines[..first]
            .iter()
            .any(|l| l.starts_with("gha2db.go: Running ")));
        assert!(!lines[..first]
            .iter()
            .any(|l| l.contains("2015-01-01-15.json.gz")));
        assert_eq!(s.count_prefix(0, "Widened commit id column(s)"), 11);
        assert_eq!(s.count_prefix(0, "Warning: cannot"), 0);
        // nothing is left to do for the next runs
        for run in 1..3 {
            assert_eq!(s.count_prefix(run, "Widened commit id column(s)"), 0);
            assert_eq!(s.count_prefix(run, "Warning: cannot"), 0);
        }
        assert_eq!(not_wide_commit_ids(s), Vec::<String>::new());
        s.expect_line(
            0,
            "Parsed: <archive>/2015-01-01-15.json.gz: 145 JSONs, found 145 matching, events 145",
        );
        s.expect_line(
            2,
            "Parsed: <archive>/2025-11-20-12.json.gz: 191 JSONs, found 191 matching, events 191",
        );
        // every commit id is stored in full: 64 characters, in every column gha2db writes
        // (gha_payloads.commit is only filled by the pre-2015 event format)
        let stored = stored_commit_ids(s);
        let columns: Vec<&str> = stored
            .iter()
            .map(|l| l.split(": ").next().unwrap())
            .collect();
        assert_eq!(
            columns,
            vec![
                "gha_branches.sha",
                "gha_comments.commit_id",
                "gha_comments.original_commit_id",
                "gha_commits.sha",
                "gha_commits_roles.sha",
                "gha_pages.sha",
                "gha_payloads.befor",
                "gha_payloads.head",
                "gha_pull_requests.base_sha",
                "gha_pull_requests.head_sha",
                "gha_pull_requests.merge_commit_sha",
                "gha_reviews.commit_id",
            ],
            "{stored:#?}"
        );
        for l in &stored {
            assert!(l.ends_with(" 64 64"), "{stored:#?}");
        }
    });
}

#[test]
fn sha256_commit_ids_from_opendigger() {
    // The production case: GH Archive has the hour without the repository's events, OpenDigger
    // has them with their 64 character commit ids; the database has the old columns.
    let lines = sha256_lines(od_lines());
    let s = check(
        Case::new("sha256od")
            .seed(NARROW_COMMIT_IDS)
            .hour(OD_H, vec![Archive::lines(&lines[..3])])
            .od_hour(OD_H, vec![Archive::lines(&lines)])
            .args(&[OD_DAY, "12", OD_DAY, "12"])
            .args(&[OD_DAY, "12", OD_DAY, "12"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.code(1), Some(0));
        assert!(s.errors(0).is_empty() && s.errors(1).is_empty());
        let lines0 = s.lines(0);
        let pos = |prefix: &str| {
            lines0
                .iter()
                .position(|l| l.starts_with(prefix))
                .unwrap_or_else(|| panic!("no {prefix:?} line in {lines0:#?}"))
        };
        assert_eq!(s.count_prefix(0, "Widened commit id column(s)"), 11);
        assert!(pos("Widened commit id column(s) of 'gha_skip_commits'") < pos("Parsed: "));
        assert!(pos("Parsed: ") < pos("OpenDigger: 1 hour(s) to check"));
        s.expect_od(
            0,
            "OpenDigger parsed: <opendigger>/2026-12-03-12.json.gz: 191 JSONs, found 191 matching, events 188, already restored 0, too old 0",
        );
        assert_eq!(s.count("select count(*) from gha_events"), 191);
        assert_eq!(s.count_prefix(1, "Widened commit id column(s)"), 0);
        assert_eq!(not_wide_commit_ids(s), Vec::<String>::new());
        let stored = stored_commit_ids(s);
        assert!(stored.len() >= 8, "{stored:#?}");
        for l in &stored {
            assert!(l.ends_with(" 64 64"), "{stored:#?}");
        }
        assert_eq!(od_marks(s), vec!["2026-12-03 11", "2026-12-03 12"]);
    });
}

#[test]
fn commit_id_columns_only_narrow_ones_are_widened() {
    // Only two columns of two tables are narrow, one of them is varchar(50); a text column and a
    // wider varchar stay as they are. SHA-1 repositories work as before.
    let s = check(
        Case::new("sha256part")
            .seed("alter table gha_payloads alter column head type varchar(40)")
            .seed("alter table gha_reviews alter column commit_id type varchar(50)")
            .seed("alter table gha_commits alter column sha type text")
            .seed("alter table gha_branches alter column sha type varchar(200)")
            .fixture(H2015)
            .args(&["2015-01-01", "15", "2015-01-01", "15"]),
    );
    both(&s, |s| {
        assert_eq!(s.code(0), Some(0));
        assert_eq!(s.count_prefix(0, "Widened commit id column(s)"), 2);
        s.expect_line(
            0,
            "Widened commit id column(s) of 'gha_payloads' table to varchar(64): head",
        );
        s.expect_line(
            0,
            "Widened commit id column(s) of 'gha_reviews' table to varchar(64): commit_id",
        );
        assert_eq!(
            not_wide_commit_ids(s),
            vec![
                "gha_branches.sha=character varying(200)".to_string(),
                "gha_commits.sha=text".to_string()
            ]
        );
        assert_eq!(s.count("select count(*) from gha_events"), 145);
        let stored = stored_commit_ids(s);
        assert!(!stored.is_empty());
        for l in &stored {
            assert!(l.ends_with(" 40 40"), "{stored:#?}");
        }
    });
}

// ---------------------------------------------------------------------------
// One event = one transaction
// ---------------------------------------------------------------------------

/// The first event of the hour whose comment is longer than `limit` characters: its position
/// in the hour and its `id` (pre-2015 events have none).
fn first_long_comment(lines: &[String], limit: usize) -> (usize, String) {
    lines
        .iter()
        .enumerate()
        .find_map(|(i, l)| {
            let ev: serde_json::Value = serde_json::from_str(l).unwrap();
            let body = ev["payload"]["comment"]["body"].as_str()?;
            (body.chars().count() > limit)
                .then(|| (i, ev["id"].as_str().unwrap_or_default().to_string()))
        })
        .expect("no comment longer than the limit")
}

/// `table=rows` of every table that has rows of this event.
fn event_rows(s: &Side, id: &str) -> Vec<String> {
    let mut v = Vec::new();
    for t in s.column(
        "select table_name::text from information_schema.columns \
         where table_schema = 'public' and column_name = 'event_id' order by 1",
    ) {
        let n = s.count(&format!(
            "select count(*) from \"{t}\" where event_id = {id}"
        ));
        if n > 0 {
            v.push(format!("{t}={n}"));
        }
    }
    let n = s.count(&format!("select count(*) from gha_events where id = {id}"));
    if n > 0 {
        v.push(format!("gha_events={n}"));
    }
    v
}

const EVENTS_WITHOUT_PAYLOAD: &str = "select count(*) from gha_events e where not exists \
     (select 1 from gha_payloads p where p.event_id = e.id)";

/// A run dies in the middle of an event (its comment does not fit `gha_comments.body`, narrowed
/// to `limit` characters): the events before it are stored, nothing of that event is. The
/// column is repaired and the next run stores the event and the rest of the hour: the database
/// is the one a run that never failed leaves (one organization id apart in the pre-2015 format,
/// see below). `half_written` counts the events that have their first rows without the later
/// ones, `old` is the pre-2015 format.
fn event_transaction(
    names: [&'static str; 3],
    hour: &str,
    lines: Vec<String>,
    old: bool,
    limit: usize,
    half_written: &str,
) -> Option<()> {
    let narrow = format!("alter table gha_comments alter column body type varchar({limit})");
    let (pos, id) = first_long_comment(&lines, limit);
    assert!(pos > 0 && pos + 1 < lines.len(), "{pos} of {}", lines.len());
    let (day, h) = hour.rsplit_once('-').unwrap();
    let args = [day, h, day, h];
    let error = format!("Error: 'pq: value too long for type character varying({limit})'");
    let case = |name: &'static str| {
        let c = Case::new(name).hour(hour, vec![Archive::lines(&lines)]);
        if old {
            c.env("GHA2DB_OLDFMT", "1")
        } else {
            c
        }
    };

    // The failing run alone
    let failed = check(case(names[0]).seed(&narrow).args(&args));
    both(&failed, |s| {
        assert_eq!(s.code(0), Some(2));
        assert_eq!(s.errors(0), vec![error.clone()]);
        assert_eq!(s.count_prefix(0, "Parsed: "), 0);
        // the transaction of the failing event wrote rows before it failed: nothing of them is left
        assert!(s
            .lines(0)
            .iter()
            .any(|l| l.starts_with("insert into gha_comments(")));
        assert_eq!(s.count(half_written), 0, "half written events");
        if old {
            // pre-2015 events have no id; the event without a payload is stored (its event row alone)
            assert_eq!(s.count(EVENTS_WITHOUT_PAYLOAD), 1);
        } else {
            // every line of the hour is an event of the project: the events before the failing one
            assert_eq!(s.count("select count(*) from gha_events"), pos as i64);
            assert_eq!(event_rows(s, &id), Vec::<String>::new());
        }
    });
    let stored = {
        let (go, rs) = failed.as_ref()?;
        let n = go.count("select count(*) from gha_events");
        assert_eq!(n, rs.count("select count(*) from gha_events"));
        assert!(n > 0);
        n
    };

    // The failing run, the repair, the next run - and a run that never failed
    let repaired = check(
        case(names[1])
            .seed(&narrow)
            .before_run(1, "alter table gha_comments alter column body type text")
            .args(&args)
            .args(&args),
    );
    let clean = check(case(names[2]).args(&args));
    let ((go, rs), (clean_go, clean_rs)) = (repaired?, clean?);
    for (s, c) in [(&go, &clean_go), (&rs, &clean_rs)] {
        assert_eq!(s.code(0), Some(2));
        assert_eq!(s.errors(0), vec![error.clone()]);
        assert_eq!(s.code(1), Some(0));
        assert!(s.errors(1).is_empty());
        assert_eq!(c.code(0), Some(0));
        // the next run stores the failing event and the events after it (a pre-2015 event
        // without a payload is stored and not counted as written)
        let total = c.count("select count(*) from gha_events");
        assert!(total > stored, "{total} {stored}");
        let without = c.count(EVENTS_WITHOUT_PAYLOAD);
        assert_eq!(without > 0, old);
        let parsed = |s: &Side, run: usize, written: i64| {
            let lines = s.lines(run);
            let l = lines
                .iter()
                .find(|l| l.starts_with("Parsed: "))
                .unwrap_or_else(|| panic!("no Parsed line: {lines:#?}"));
            assert!(l.ends_with(&format!(" matching, events {written}")), "{l}");
        };
        parsed(c, 0, total - without);
        parsed(s, 1, total - stored - (without - i64::from(old)));
        assert_eq!(s.count(half_written), 0, "half written events");
        assert_eq!(s.count(EVENTS_WITHOUT_PAYLOAD), without);
        if !old {
            assert!(!event_rows(s, &id).is_empty());
            assert_eq!(event_rows(s, &id), event_rows(c, &id));
        }
        let (mut data, clean_data) = (s.data(), c.data());
        if old {
            // The pre-2015 format has no organization ids: an event row gets the id its
            // organization has in gha_orgs, none when the event is the first one of the
            // organization (the organization is stored after that lookup). The organization and
            // the repository are written before the transaction of the event, so the failed run
            // left the organization of the failing event (its first event) and the next run
            // stored the event with the organization id. Nothing else differs.
            let (cols, rows) = data[0].get_mut("gha_events").unwrap();
            let clean_rows = &clean_data[0]["gha_events"].1;
            let org = cols.iter().position(|c| c == "org_id").unwrap();
            assert_eq!(rows.len(), clean_rows.len());
            let differ: Vec<usize> = (0..rows.len())
                .filter(|&i| rows[i] != clean_rows[i])
                .collect();
            assert_eq!(differ.len(), 1, "{differ:?}");
            let i = differ[0];
            assert_eq!(clean_rows[i][org], "<nil>");
            assert_eq!(
                s.count(&format!(
                    "select count(*) from gha_orgs where id = {}",
                    rows[i][org]
                )),
                1
            );
            rows[i][org] = "<nil>".to_string();
        }
        assert_eq!(data, clean_data, "{}", s.bin_str);
    }
    Some(())
}

#[test]
fn event_transaction_failed_event_leaves_nothing() {
    // Production, 2026-12-08: an insert in the middle of an event failed (a 64 character commit
    // id); the event and payload rows were written before, outside the transaction, and stayed.
    // Every later run found the event row, skipped the event and its other rows were never
    // written. 2015+ format: a comment event without its comment is half written (every event
    // has its payload row).
    event_transaction(
        ["eventtxfail", "eventtxnext", "eventtxclean"],
        H2015,
        fixture_lines(H2015),
        false,
        400,
        "select count(*) from gha_events e where e.type like '%CommentEvent' and not exists \
         (select 1 from gha_comments c where c.event_id = e.id)",
    );
}

#[test]
fn event_transaction_old_format_failed_event_leaves_nothing() {
    // The pre-2015 format: every event with a payload row has a row in gha_forkees, written
    // after it. An event without a payload has only its event row, stored in its own
    // transaction: one of the events before the failing one is made such an event.
    let mut lines = fixture_lines(H2013);
    let (pos, _) = first_long_comment(&lines, 300);
    let at = lines[..pos]
        .iter()
        .position(|l| l.contains(r#""payload":{},"#) && l.contains(r#""type":"ForkEvent""#))
        .expect("no fork event before the failing event");
    lines[at] = lines[at].replace(r#""payload":{},"#, r#""payload":null,"#);
    event_transaction(
        ["eventtxoldfail", "eventtxoldnext", "eventtxoldclean"],
        H2013,
        lines,
        true,
        300,
        "select count(*) from gha_payloads p where not exists \
         (select 1 from gha_forkees f where f.event_id = p.event_id)",
    );
}
