//! Logging — port of `log.go`.
//!
//! `printf` is the DevStats logger: it prints to stdout (prefixed with
//! `YYYY-MM-DD HH:MM:SS <project>/<program>: ` unless `GHA2DB_SKIPTIME` is set)
//! and, unless `GHA2DB_SKIPLOG` is set, records the message in the
//! `gha_logs` table of the `devstats` database.
//!
//! The first call initializes a private context (`Ctx::init()`), prints the
//! build information line (`Compiled ..., commit: ... on ... using ...`) when
//! `GHA2DB_DEBUG >= 0` and stores it in the log table too — exactly what the
//! Go library does.

use std::cell::Cell;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

use chrono::{DateTime, FixedOffset, Local};

use crate::consts;
use crate::context::Ctx;
use crate::pg::{PgConn, SqlArg};
use crate::time::to_ymdhms_date;

/// Build stamp, e.g. `2026-09-10_05:00:00PM` (set at build time through the
/// `DEVSTATS_BUILD_STAMP` environment variable, see `compile.sh`).
pub const BUILD_STAMP: &str = match option_env!("DEVSTATS_BUILD_STAMP") {
    Some(v) => v,
    None => "None",
};
/// Git commit hash of the build (`DEVSTATS_GIT_HASH`).
pub const GIT_HASH: &str = match option_env!("DEVSTATS_GIT_HASH") {
    Some(v) => v,
    None => "None",
};
/// Host the binary was built on (`DEVSTATS_HOST_NAME`).
pub const HOST_NAME: &str = match option_env!("DEVSTATS_HOST_NAME") {
    Some(v) => v,
    None => "None",
};
/// Compiler version used for the build (`DEVSTATS_RUST_VERSION`).
pub const COMPILER_VERSION: &str = match option_env!("DEVSTATS_RUST_VERSION") {
    Some(v) => v,
    None => "None",
};

/// Data needed to make the DB log inserts.
pub struct LogContext {
    pub ctx: Ctx,
    pub con: PgConn,
    pub prog: String,
    pub proj: String,
    pub run_dt: DateTime<FixedOffset>,
}

static LOG_CTX: OnceLock<LogContext> = OnceLock::new();
static LOG_INITIALIZED: AtomicBool = AtomicBool::new(false);

thread_local! {
    static INITIALIZING: Cell<bool> = const { Cell::new(false) };
}

/// Program name: last path component of `argv[0]`.
pub fn program_name() -> String {
    let arg0 = std::env::args().next().unwrap_or_default();
    arg0.rsplit('/').next().unwrap_or("").to_string()
}

fn new_log_context() -> LogContext {
    let mut ctx = Ctx::default();
    ctx.init();
    ctx.pg_db = consts::DEVSTATS.to_string();
    let con = crate::pg::pg_conn(&ctx);
    let prog = program_name();
    let proj = ctx.project.clone();
    // Go: `time.Now()` — the local zone; a `timestamp` column keeps the wall-clock time.
    let now = Local::now().fixed_offset();
    if ctx.debug >= 0 {
        let info = format!(
            "Compiled {}, commit: {} on {} using {}",
            BUILD_STAMP, GIT_HASH, HOST_NAME, COMPILER_VERSION
        );
        write_stdout(&format!("{}\n", info));
        let _ = crate::pg::exec_sql(
            &con,
            &ctx,
            &format!(
                "insert into gha_logs(prog, proj, run_dt, msg) {}",
                crate::pg::n_values(4)
            ),
            &[
                SqlArg::from(prog.as_str()),
                SqlArg::from(proj.as_str()),
                SqlArg::from(now),
                SqlArg::from(info.as_str()),
            ],
        );
    }
    // Go disables QOut around every log insert; the log context is private so
    // it can simply stay disabled.
    ctx.q_out = false;
    LogContext {
        ctx,
        con,
        prog,
        proj,
        run_dt: now,
    }
}

fn log_ctx() -> Option<&'static LogContext> {
    if let Some(lc) = LOG_CTX.get() {
        return Some(lc);
    }
    // A `printf` issued *while* the log context is being created (e.g. from
    // `Ctx::init()` reporting a bad variable) must not recurse into the
    // initialization: fall back to plain printing.
    if INITIALIZING.with(|f| f.get()) {
        return None;
    }
    INITIALIZING.with(|f| f.set(true));
    let lc = LOG_CTX.get_or_init(new_log_context);
    INITIALIZING.with(|f| f.set(false));
    LOG_INITIALIZED.store(true, Ordering::SeqCst);
    Some(lc)
}

fn write_stdout(s: &str) {
    write_stdout_bytes(s.as_bytes());
}

/// `fmt.Printf` to stdout: a write to a closed pipe kills the process with
/// `SIGPIPE` like Go's `os.epipecheck`, other write errors are ignored (Go's
/// `Printf` returns them and every caller drops the result).
fn write_stdout_bytes(s: &[u8]) {
    let mut out = std::io::stdout().lock();
    if let Err(e) = out.write_all(s).and_then(|()| out.flush()) {
        crate::error::die_on_stdio_epipe(&e);
    }
}

/// Go `LogMsgLimit`: a message with more bytes than this (512 KiB) is not written to `gha_logs`
/// in full, see [`cap_log_msg`].
pub const LOG_MSG_LIMIT: usize = 512 * 1024;

/// Go `CapLogMsg`: the text of a message as `gha_logs` gets it: unchanged when it has at most
/// [`LOG_MSG_LIMIT`] bytes, else its first and its last `LOG_MSG_LIMIT / 2` bytes with a note
/// between them that says how many bytes were removed. Both cuts are at UTF-8 character
/// boundaries, so a kept part can be up to 3 bytes shorter. A tool logs the whole output of a
/// command that failed as one message (megabytes for ghapi2db of a big project): such a row
/// matches almost any search of the logs. Standard output always gets the full text.
pub fn cap_log_msg(msg: &str) -> std::borrow::Cow<'_, str> {
    if msg.len() <= LOG_MSG_LIMIT {
        return std::borrow::Cow::Borrowed(msg);
    }
    let mut head = LOG_MSG_LIMIT / 2;
    while !msg.is_char_boundary(head) {
        head -= 1;
    }
    let mut tail = msg.len() - LOG_MSG_LIMIT / 2;
    while !msg.is_char_boundary(tail) {
        tail += 1;
    }
    std::borrow::Cow::Owned(format!(
        "{}\n(... {} bytes removed ...)\n{}",
        &msg[..head],
        tail - head,
        &msg[tail..]
    ))
}

/// [`printf`] for a message that may not be valid UTF-8 (a Go string built
/// from raw column bytes): the bytes reach stdout unchanged, the `gha_logs`
/// copy is lossily converted.
pub fn printf_bytes(msg: &[u8]) -> usize {
    match std::str::from_utf8(msg) {
        Ok(s) => printf(s),
        Err(_) => {
            let Some(lc) = log_ctx() else {
                write_stdout_bytes(msg);
                return msg.len();
            };
            let mut out = Vec::new();
            if lc.ctx.log_time {
                out.extend_from_slice(
                    format!("{} {}/{}: ", to_ymdhms_date(Local::now()), lc.proj, lc.prog)
                        .as_bytes(),
                );
            }
            out.extend_from_slice(msg);
            write_stdout_bytes(&out);
            if lc.ctx.log_to_db {
                let lossy = String::from_utf8_lossy(msg).into_owned();
                let trimmed = cap_log_msg(lossy.trim_matches([' ', '\t', '\n', '\r']));
                let _ = crate::pg::exec_sql(
                    &lc.con,
                    &lc.ctx,
                    &format!(
                        "insert into gha_logs(prog, proj, run_dt, msg) {}",
                        crate::pg::n_values(4)
                    ),
                    &[
                        SqlArg::from(lc.prog.as_str()),
                        SqlArg::from(lc.proj.as_str()),
                        SqlArg::from(lc.run_dt),
                        SqlArg::from(trimmed.as_ref()),
                    ],
                );
            }
            out.len()
        }
    }
}

/// Print `msg` to stdout (with the time/project/program prefix when enabled)
/// and record it in the `gha_logs` table (Go `Printf`). Returns the number of
/// bytes written to stdout.
pub fn printf(msg: &str) -> usize {
    let Some(lc) = log_ctx() else {
        write_stdout(msg);
        return msg.len();
    };
    let out = if lc.ctx.log_time {
        format!(
            "{} {}/{}: {}",
            to_ymdhms_date(Local::now()),
            lc.proj,
            lc.prog,
            msg
        )
    } else {
        msg.to_string()
    };
    write_stdout(&out);
    if lc.ctx.log_to_db {
        let trimmed = cap_log_msg(msg.trim_matches([' ', '\t', '\n', '\r']));
        let _ = crate::pg::exec_sql(
            &lc.con,
            &lc.ctx,
            &format!(
                "insert into gha_logs(prog, proj, run_dt, msg) {}",
                crate::pg::n_values(4)
            ),
            &[
                SqlArg::from(lc.prog.as_str()),
                SqlArg::from(lc.proj.as_str()),
                SqlArg::from(lc.run_dt),
                SqlArg::from(trimmed.as_ref()),
            ],
        );
    }
    out.len()
}

/// `printf!` — formatted [`printf`].
#[macro_export]
macro_rules! printf {
    ($($arg:tt)*) => {
        $crate::log::printf(&format!($($arg)*))
    };
}

/// Go `ClearDBLogs`: delete `gha_logs` rows older than `GHA2DB_MAX_LOG_AGE`
/// from the `devstats` database (unless `GHA2DB_SKIP_PDB` is set).
pub fn clear_db_logs() {
    let mut ctx = Ctx::default();
    ctx.init();
    ctx.pg_db = consts::DEVSTATS.to_string();
    if ctx.skip_pdb {
        return;
    }
    let con = crate::pg::pg_conn(&ctx);
    println!("Clearing old DB logs.");
    crate::pg::exec_sql_with_err(
        &con,
        &ctx,
        &format!(
            "delete from gha_logs where dt < now() - '{}'::interval",
            ctx.clear_db_period
        ),
        &[],
    );
    con.close();
}

/// Has the logger been initialized (Go `IsLogInitialized`)?
pub fn is_log_initialized() -> bool {
    LOG_INITIALIZED.load(Ordering::SeqCst)
}

/// The initialized log context, if any.
pub fn log_context() -> Option<&'static LogContext> {
    LOG_CTX.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_info_defaults() {
        // Not set by `cargo test` (only compile.sh exports the variables).
        assert!(!BUILD_STAMP.is_empty());
        assert!(!GIT_HASH.is_empty());
        assert!(!HOST_NAME.is_empty());
        assert!(!COMPILER_VERSION.is_empty());
    }

    #[test]
    fn program_name_is_basename() {
        let p = program_name();
        assert!(!p.contains('/'));
        assert!(!p.is_empty());
    }

    /// A message of more than `LOG_MSG_LIMIT` bytes is written to the logs table as its first
    /// and last halves of the limit with a note between them; shorter messages are not changed
    /// (the cases of Go `TestCapLogMsg`).
    #[test]
    fn cap_log_msg_cases() {
        let limit = LOG_MSG_LIMIT;
        let half = limit / 2;
        assert_eq!(limit, 524288);
        let note = |removed: usize| format!("\n(... {removed} bytes removed ...)\n");
        // n bytes of ASCII with a different character at every position of a 64 byte cycle
        let text =
            |n: usize| -> String { (0..n).map(|i| (b'0' + (i % 64) as u8) as char).collect() };
        // ASCII text of `total` bytes with the string `s` starting at byte `at`
        let around = |total: usize, at: usize, s: &str| -> String {
            format!("{}{}{}", text(at), s, text(total - at - s.len()))
        };
        let big = text(9281556);
        let over = text(limit + 1);
        let mega = text(1 << 20);
        let cases: Vec<(&str, String, String)> = vec![
            ("empty", String::new(), String::new()),
            (
                "short",
                "ghapi2db: 1 GitHub API call(s) failed".to_string(),
                "ghapi2db: 1 GitHub API call(s) failed".to_string(),
            ),
            ("one byte under the limit", text(limit - 1), text(limit - 1)),
            ("exactly the limit", text(limit), text(limit)),
            (
                "multi-byte text of exactly the limit",
                "€".repeat(limit / 3) + "ab",
                "€".repeat(limit / 3) + "ab",
            ),
            (
                "one byte over the limit",
                over.clone(),
                format!("{}{}{}", &over[..half], note(1), &over[half + 1..]),
            ),
            (
                "a megabyte",
                mega.clone(),
                format!(
                    "{}{}{}",
                    &mega[..half],
                    note((1 << 20) - limit),
                    &mega[(1 << 20) - half..]
                ),
            ),
            (
                "the 9.3 MB output of a failed command",
                big.clone(),
                format!(
                    "{}{}{}",
                    &big[..half],
                    note(big.len() - limit),
                    &big[big.len() - half..]
                ),
            ),
            // the first cut falls inside a character: the kept beginning ends before that character
            (
                "2 byte character over the first cut",
                around(limit + 100, half - 1, "ż"),
                format!(
                    "{}{}{}",
                    text(half - 1),
                    note(100 + 1),
                    &around(limit + 100, half - 1, "ż")[half + 100..]
                ),
            ),
            (
                "3 byte character over the first cut",
                around(limit + 100, half - 2, "€"),
                format!(
                    "{}{}{}",
                    text(half - 2),
                    note(100 + 2),
                    &around(limit + 100, half - 2, "€")[half + 100..]
                ),
            ),
            (
                "4 byte character over the first cut",
                around(limit + 100, half - 3, "😀"),
                format!(
                    "{}{}{}",
                    text(half - 3),
                    note(100 + 3),
                    &around(limit + 100, half - 3, "😀")[half + 100..]
                ),
            ),
            (
                "a character that ends at the first cut is kept",
                around(limit + 100, half - 3, "€"),
                format!(
                    "{}€{}{}",
                    text(half - 3),
                    note(100),
                    &around(limit + 100, half - 3, "€")[half + 100..]
                ),
            ),
            // the second cut falls inside a character: the kept end starts after that character
            (
                "2 byte character over the second cut",
                around(limit + 100, half + 100 - 1, "ż"),
                format!(
                    "{}{}{}",
                    text(half),
                    note(100 + 1),
                    &around(limit + 100, half + 100 - 1, "ż")[half + 100 + 1..]
                ),
            ),
            (
                "4 byte character over the second cut",
                around(limit + 100, half + 100 - 1, "😀"),
                format!(
                    "{}{}{}",
                    text(half),
                    note(100 + 3),
                    &around(limit + 100, half + 100 - 1, "😀")[half + 100 + 3..]
                ),
            ),
            (
                "a character that starts at the second cut is kept",
                around(limit + 100, half + 100, "😀"),
                format!(
                    "{}{}{}",
                    text(half),
                    note(100),
                    &around(limit + 100, half + 100, "😀")[half + 100..]
                ),
            ),
            // all of it multi-byte: 3 byte characters, both cuts move
            (
                "3 byte characters only",
                "€".repeat(limit),
                format!(
                    "{}{}{}",
                    "€".repeat(half / 3),
                    note(3 * limit - 2 * (half / 3) * 3),
                    "€".repeat(half / 3)
                ),
            ),
        ];
        for (index, (name, msg, expected)) in cases.iter().enumerate() {
            let got = cap_log_msg(msg);
            assert!(
                got == expected.as_str(),
                "test number {} ({name}): expected {} bytes, got {} bytes",
                index + 1,
                expected.len(),
                got.len()
            );
            // a message that fits is not copied
            assert_eq!(
                matches!(got, std::borrow::Cow::Borrowed(_)),
                msg.len() <= limit,
                "test number {} ({name})",
                index + 1
            );
            assert!(msg.len() <= limit || got.len() <= limit + note(msg.len()).len());
        }
    }
}
