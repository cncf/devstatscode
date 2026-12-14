# DevStats — Rust port

Rust rewrite of the DevStats Go binaries from `cmd/*`, developed program by
program. Everything Rust-related lives in this `rust/` directory; the Go sources
in the repository root stay the reference until the port is complete.

Every ported binary is a **drop-in replacement**: same executable name, same
environment variables, same command-line arguments, same stdout on success,
same exit codes and same stdout/stderr placement of messages. Scripts in
`cncf/devstats`, `devstats-docker-images`, `devstats-helm`, … must not notice
the difference.

## Status

| Binary       | Go source         | Rust crate        | Tests (unit / Go⇄Rust) |
|--------------|-------------------|-------------------|------------------------|
| `tsplit`     | `cmd/tsplit`      | `cmd/tsplit`      | 10 / 10                |
| `replacer`   | `cmd/replacer`    | `cmd/replacer`    | 10 / 27                |
| `splitcrons` | `cmd/splitcrons`  | `cmd/splitcrons`  | 9 / 30                 |
| `structure`  | `cmd/structure`   | `cmd/structure`   | — / 18 (PostgreSQL)    |
| `tags`       | `cmd/tags`        | `cmd/tags`        | 2 / 21 (PostgreSQL)    |
| `runq`       | `cmd/runq`        | `cmd/runq`        | 3 / 49 (PostgreSQL)    |
| `vars`       | `cmd/vars`        | `cmd/vars`        | 3 / 35 (PostgreSQL)    |
| `columns`    | `cmd/columns`     | `cmd/columns`     | 2 / 38 (PostgreSQL)    |
| `devstats`   | `cmd/devstats`    | `cmd/devstats`    | 2 / 37 (PostgreSQL)    |
| `hide_data`  | `cmd/hide_data`   | `cmd/hide_data`   | 2 / 36 (PostgreSQL)    |
| `website_data` | `cmd/website_data` | `cmd/website_data` | 3 / 36 (PostgreSQL) |
| `webhook`    | `cmd/webhook`     | `cmd/webhook`     | 5 / 21 (HTTP servers)  |
| `sqlitedb`   | `cmd/sqlitedb`    | `cmd/sqlitedb`    | 5 / 36 (SQLite)        |
| `merge_dbs`  | `cmd/merge_dbs`   | `cmd/merge_dbs`   | 4 / 49 (PostgreSQL)    |
| `reconcile_dbs` | `cmd/reconcile_dbs` | `cmd/reconcile_dbs` | 14 (+6 lib) / 42 (PostgreSQL) |
| `gha2db_sync` | `cmd/gha2db_sync` | `cmd/gha2db_sync` | 10 / 98 (PostgreSQL)  |
| `import_affs` | `cmd/import_affs` | `cmd/import_affs` | 18 / 63 (PostgreSQL)  |
| `calc_metric` | `cmd/calc_metric` | `cmd/calc_metric` | 6 / 98 (PostgreSQL)   |
| `annotations` | `cmd/annotations` | `cmd/annotations` | 5 / 73 (PostgreSQL + git) |
| `get_repos`  | `cmd/get_repos`   | `cmd/get_repos`   | 4 / 155 (PostgreSQL + git) |
| `sync_issues` | `cmd/sync_issues` | `cmd/sync_issues` | 10 / 53 (PostgreSQL + fake GitHub API) |
| `ghapi2db`   | `cmd/ghapi2db`    | `cmd/ghapi2db`    | 10 / 164 (PostgreSQL + fake GitHub REST/GraphQL API) |
| `gha2db`     | `cmd/gha2db`      | `cmd/gha2db`      | 5 (+9 lib) / 60 (PostgreSQL + fake GH Archive) |
| `api`        | `cmd/api`         | `cmd/api`         | 10 / 17 scenarios ≈ 330 requests (HTTP servers + PostgreSQL) |

All 24 binaries of `cmd/*` are ported (`reconcile_dbs` is a 2026-09 addition
written in Go and Rust at the same time).

Beyond the test suites the Rust binaries were validated live in the
`devstats-test` Kubernetes namespace (2026-09-12) side by side with the Go
ones, using the `RUST=1` images of `../devstats-docker-images`: every project
was synced with both image kinds, the shared affiliations import was alternated
Go→Rust→Go, a per-project affiliations recompute (`riff`, 100 tables) was
compared table by table between Go and Rust — 100 % content-identical (the
only physical difference is the column order of the recreated `s*` tables:
Go's random map iteration vs. Rust's sorted order, see the `WriteTSPoints`
note below) — and backups, the API server, the static site and the reports
image were exercised on both kinds. Items 46–53 of the bugs list were found by
that validation.

Shared library code lives in the `devstatscode` crate — the port of the root Go
package (`lib`): `Ctx` (`context.go`, all `GHA2DB_*` knobs), logging, env
syncing, signals, `ExecCommand`, string/time/hash/unicode helpers, the JSON and
YAML formatters (`yamlv2` is a byte-exact `gopkg.in/yaml.v2` encoder + decoder
rules), `gomath` (bit-exact Go `math.Pow/Exp/Log`) and the `goregex` Go→Rust
regexp adapter, and `pg` — the PostgreSQL layer (`pg_conn.go`, a `database/sql`
+ lib/pq work-alike on our own wire-protocol client; 120 unit tests + 11
DB-backed tests including a differential run against a Go probe). Every DB-free
Go table test is ported as a Rust unit test. `github` is the subset of
`google/go-github` v38 the tools use (client with per-category rate limit
cache, `RateLimitError`/`AbuseRateLimitError`/`AcceptedError`/`ErrorResponse`
with Go's wording, Go-style redirect following, `Issues.Get`,
`PullRequests.Get`, `Issues.ListRepositoryEvents`, `Repositories.ListLanguages`,
`Repositories.License`, `Repositories.ListCommits`, `Issues.ListComments`,
`PullRequests.ListComments`, `Repositories.ListComments`, `PullRequests.List`,
`PullRequests.ListReviews`, `Repositories.ListForks`,
`Repositories.ListReleases`, `RateLimits`, raw GraphQL POSTs) and `ghapi` the
port of `ghapi.go` (`GHClient`, `GetRateLimits`, `HandlePossibleError`,
`ArtificialEvent`/`ArtificialPREvent`, `SyncIssuesState`, …); `restore` is the
port of the root `restore.go` (`RestoreIssueComment`/`ReviewComment`/
`CommitComment`/`Review`/`Fork`/`Release`/`Star`, `findRawEventID`,
`RunEventIDsPostprocess`).

Supported platforms: **Linux and FreeBSD** (the checkout is shared between an
Ubuntu bhyve VM and its FreeBSD host, so every OS builds into its own
`target/<os>/` directory — see `env.sh`).

## Layout

```
rust/
├── Cargo.toml          workspace (all crates below)
├── compile.sh          build all binaries (release) -> target/<os>/release/<name>
├── test.sh             fmt + clippy + unit + Go⇄Rust compatibility tests
├── env.sh              shared helpers for the scripts (per-OS target dir, toolchain PATH)
├── Makefile            thin portable (bmake/gmake) wrapper around the two scripts
├── devstatscode/       shared library crate (port of the root Go package `lib`)
│   ├── src/*.rs        one module per Go file (see the table in src/lib.rs)
│   └── tests/          Go-generated vectors (yaml.v2 encoder, math.Pow/Exp/Log)
├── cmd/<name>/         one binary crate per Go program
│   ├── src/main.rs
│   └── tests/compat.rs Go⇄Rust differential tests for that binary
├── compat/             test harness: builds the Go reference binary, runs both,
│   └── fixtures/       compares outcomes; real-world fixtures
└── docs/               Rust-only design notes (no code):
    └── ghapi2db-gha-gaps.md  2026-09-14 research: GH Archive degradation measured, what the
                              GitHub API still offers, phased proposal to extend ghapi2db/get_repos
```

The bot-exclusion fixtures (`compat/fixtures/{tags/data,website_data,runq/data}/util_sql/exclude_bots.sql`,
`calc_metric/exclude_bots.sql`, `structure/util_sql/exclude_bots_table_insert.sql`, `runq/data/util_sql/actors.sql`)
are verbatim copies of `../devstats/util_sql/*`; `../devstats/devel/regen_bot_lists.py` re-syncs them whenever
the bot list changes (the tests compare Go vs Rust dynamically, so any list works, but keeping the real one exercises
the real `%[%bot]%`-style patterns).

## Build

```sh
cd rust
./compile.sh                 # release build, stripped: target/<os>/release/{tsplit,replacer,splitcrons,structure,tags,runq,vars,columns,devstats,hide_data,website_data,webhook,sqlitedb,merge_dbs,reconcile_dbs,gha2db_sync,import_affs,calc_metric,annotations,get_repos,sync_issues,ghapi2db,gha2db,api}
BINDIR=$GOPATH/bin ./compile.sh   # ... and copy them there (same as `make install`)
make / make install          # equivalents via the Makefile
./compile.sh --musl          # static Linux binaries (x86_64-unknown-linux-musl, as the docker images ship them;
                             # `make static-bins`): target/<os>/x86_64-unknown-linux-musl/release/<name>;
                             # needs `rustup target add x86_64-unknown-linux-musl` + a musl C compiler
                             # (Ubuntu: musl-tools). -p NAME builds only cmd/NAME (repeatable).
make grafana-tools           # static replacer, sqlitedb, runq -> ../../devstats-docker-images/rust-bins
                             # (RUST_BINS=dir to change), for ../devstats/devel/create_grafana_shared_data.sh
../cleanup.sh                # afterwards: drop every build/test artifact (cargo deps/incremental/
                             # fingerprints, debug/, go-bin/, Go build+test caches, *.test, ...)
                             # keeping only the final binaries; -n = dry run, --all = also the
                             # Go module cache and ~/.cargo/{registry,git}, --docker = also the
                             # local Docker build cache / dangling images; `make cleanup` in
                             # either directory does the same
```

Requires a stable Rust toolchain (`rust-version` in `Cargo.toml`) and a C
compiler for `ring` (the TLS crypto used by `webhook` to fetch the Travis
public key — the only tool that talks to the network at run time) and for the
bundled SQLite amalgamation of `rusqlite` (`sqlitedb`, like `mattn/go-sqlite3`
in Go); no other native dependencies.

## Test

```sh
./test.sh                # rustfmt --check, clippy -D warnings, unit + Go⇄Rust compat tests
./test.sh --skip-go      # same without building/comparing the Go binaries
./test.sh --skip-db      # same without the PostgreSQL-backed tests
./test.sh --lint-only    # only rustfmt/clippy
./test.sh -- -p replacer # extra args go to `cargo test`
make test / make check   # equivalents via the Makefile
```

The compatibility tests (`cmd/<name>/tests/compat.rs`) build the Go program
from `../cmd/<name>/*.go` into `target/go-bin/` (needs `go` on `PATH`,
`/usr/local/go/bin/go`, or `DEVSTATS_GO=/path/to/go`) and run **both**
binaries on the same inputs — real fixtures and invocations copied from the
DevStats shell scripts — asserting identical exit codes, stdout (and stderr or
resulting files where that is part of the contract). Set
`DEVSTATS_SKIP_GO_COMPAT=1` to run without a Go toolchain.

Every Go test of the original repository has a Rust twin: the table-driven
unit tests (`context`, `gha`, `time`, `string`, `pg` helpers, …) live in the
`mod tests` of the corresponding module with the Go tables copied 1:1
(`*_go_table` tests), and the PostgreSQL-backed ones in
`devstatscode/tests/`: `pg_db.rs` (`TestPostgres`), `series_db.rs`
(`TestProcessAnnotations`, 15 cases), `annotation_regexp.rs`
(`TestAnnotationRegexp`, 264 rows) and `metrics_yaml.rs` — the port of the
sibling repository's `devstats/metrics_test.go`, which runs the 70 Kubernetes
metric cases of `devstats/tests.yaml` (fixtures, tags, `{{…}}` substitutions,
`CompareSlices2D` semantics) against a scratch `dbtest_metrics` database. It
needs a `devstats` checkout (`DEVSTATS_DIR=/path/to/devstats`, default
`../../../devstats`; skipped when absent). The `tests.yaml` cases that also
fail under Go because the fixtures are older than the metric SQL are listed in
`KNOWN_STALE` (executed and reported, fatal only with `METRICS_TEST_STRICT=1`);
one collation-dependent case is ignored on non-glibc PostgreSQL servers.
`TEST_METRICS=metric1,metric2` selects cases like in Go.

## Compatibility notes

* Fatal errors (`lib.FatalOnError` in Go) keep the production behaviour: message
  to stderr, 60 s pause unless `NO_FATAL_DELAY` is set, exit code 2.
  Go's stack trace is not reproduced.
* Wording of *parse* errors produced by the standard library may differ
  (e.g. an invalid `SIZE`); the exit code and the stream (stderr) are the same.
* Regular expressions written for Go's `regexp` (RE2 syntax) are translated by
  `devstatscode::goregex` before compilation with the `regex` crate, so patterns
  used in the DevStats scripts work unchanged:
  * a `{` that does not start a `{n}`/`{n,}`/`{n,m}` repetition is literal in
    Go (`{{exclude_bots}}`) but a syntax error in `regex` → escaped;
  * `\d`, `\w`, `\s`, `\b` (and negations) are ASCII-only in Go → emitted as
    ASCII-only;
  * `[`, `&&`, `~~` inside a character class are literal in Go but set
    operators in `regex` → escaped.
  Not translated (unused in DevStats): `\Q…\E`, octal escapes like `\123`.
* JSON written by the library (`PrettyPrintJSON`, `ObjectToJSON`) has **sorted**
  object keys, 2-space indentation, `encoding/json` number formatting (`1e-7`,
  exact 64-bit integers) and `&`/`<`/`>` escaped as `\u0026` etc. — exactly
  what the Go library produces after the fix of bug 28 (jsoniter used to emit
  map keys in random order and float64-rounded integers).
* A Rust panic (Go: runtime panic with a goroutine dump) prints
  `panic: <message> [file:line]` to stderr and exits with code 2, like Go.
* A write to a closed stdout/stderr pipe (`prog | head -1` after `head` has
  exited) kills the process with `SIGPIPE` exactly like Go's `os.epipecheck`
  (nothing printed, shell status 141) — `devstatscode::error::die_on_stdio_epipe`
  / the panic hooks; Rust's default would be a `Broken pipe` panic or, for the
  `lib.Printf` port, silently continuing.
* `splitcrons`:
  * `values.yaml` is decoded with yaml.v2 rules (`devstatscode::yamlv2::de`:
    raw scalar text into string fields, YAML 1.1 ints/bools, `[3]int` length
    checks) and re-encoded **byte-for-byte** like `yaml.Marshal` (field order,
    `omitempty`, quoting, flow style `[]`); 249 Go-generated encoder vectors +
    the real `../devstats-helm/devstats-helm/values.yaml` (when present) are
    compared. Duplicate keys (last value wins, a repeated whole mapping
    replaces the earlier one) and multi-document streams (first document only)
    are decoded like yaml.v2 — `devstatscode::yamlv2::dedup` re-parses such
    input with `saphyr-parser` and re-emits it canonically before the serde
    decode (the live `devstats-helm/projects.yaml` once shipped a repeated
    `annotation_regexp`, which the Go binaries silently accepted). Deliberate
    decoder differences on malformed input only: quoted numbers are accepted
    in int fields, error wording follows serde.
  * The scheduling weights (`size^WEIGHT_POWER`, `SPLIT_ALGO=geom|invgeom|…`)
    are printed, so `math.Pow` is reproduced bit-exactly (`devstatscode::gomath`
    ports Go's `pow.go`, `exp_amd64.s`, `log_amd64.s`; the `Exp` code path —
    fused multiply-add or not — is chosen at run time from the CPU flags
    exactly like the Go binary does; verified against 1689 Go vectors).
  * Go breaks ties between equal affiliations "gap" positions in random map
    order (`sort.Slice` over a map); Rust breaks them deterministically
    (position, then project order). Only the informational `gap=` figures can
    differ, and only when two projects share a slot.
  * Default mode keeps the valid, non-colliding schedules found in
    `values.yaml` and only places new/colliding/invalid projects into the gaps
    (`RESPLIT_ALL=1` recomputes everything, `PLACE=p1,p2` forces projects);
    the kept/placed report, the gap insertion and the idempotency (feeding
    the output back changes nothing) are compared Go⇄Rust on a dedicated
    fixture (`values-preserve.yaml`).
  * `kubectl` is invoked with the same argument vectors (checked by a fake
    `kubectl` that logs its calls); the child's stdout/stderr are relayed as
    in Go (`lib.ExecCommand`).

* PostgreSQL (`devstatscode::pg`, replaces `pg_conn.go` + lib/pq + `database/sql`):
  * own implementation of the v3 wire protocol (trust / clear-text / MD5 /
    SCRAM-SHA-256 authentication; no TLS: `PG_SSL`/`sslmode` `require`/`verify-*`
    are errors, `disable`/`allow`/`prefer` connect in clear text — DevStats
    always uses `disable`). Connection parameters follow lib/pq's DSN rules,
    including the `PG*` environment fallbacks (`PGTZ`, `PGAPPNAME`, ...).
  * `PgConn` behaves like `*sql.DB`: connects lazily, retries a statement once
    on a dead connection, keeps at most 2 idle connections; `Rows`/`Row`/`PgTx`
    mirror `*sql.Rows`/`*sql.Row`/`*sql.Tx` (a dropped `PgTx` rolls back).
  * values are decoded exactly as lib/pq does (all results in text format):
    `int2/4/8` → `i64`, `float4/8` → `f64`, `bool`, `text`/`varchar`/`"char"` →
    `String`, `bytea` → bytes, `timestamp`/`timestamptz`/`date`/`time` → time,
    and **everything else** (`char(n)`, `name`, `numeric`, `json(b)`, arrays,
    `uuid`, `interval`, `hll`) → raw bytes, as `[]byte` in Go. Scanning into
    `String`/`Vec<u8>`/`i64`/`i32`/`i16`/`f64`/`bool`/`DateTime`/`Option<…>`
    produces the same values and the same error texts as `database/sql`
    (`sql: Scan error on column index …`, `converting NULL to … is unsupported`,
    `sql: no rows in result set`, `pq: …` server errors with SQLSTATE code and
    condition name). Verified by a differential test that runs the same
    statements through a Go program using the real `lib.PgConn` (`rust/compat/
    go/testdata/pgprobe`) and compares every output line.
  * Time parameters keep their UTC offset and are sent exactly like lib/pq's
    `FormatTimestamp` (`2026-09-11 09:21:49.7+02:00`, `Z` for UTC), so a local
    `time.Now()` stored into a `timestamp` column keeps the wall-clock time on
    non-UTC hosts too. Wherever Go stores or prints `time.Now()` (the
    `gha_logs` rows, the `GHA2DB_LOGTIME` prefix, fatal-error timestamps) the
    Rust code uses the local zone as well.
  * Deviations: `timestamp`/`date` values print (`%v`) as `… +0000 +0000`
    exactly like Go, but `timestamptz` values print the numeric offset where Go
    prints the session zone abbreviation (`+0000 UTC`), and so does `%v` of a
    local time argument echoed by `GHA2DB_QOUT` (`+0200 +0200` instead of
    `+0200 CEST`, and no monotonic-clock `m=+0.012` suffix); text values that are
    not valid UTF-8 are decoded lossily (Go keeps the raw bytes); `DateTime<Utc>`
    destinations convert to UTC; PostgreSQL dates beyond chrono's range
    (±262143 years) are decode errors; where Go iterates a map in random order
    (tags/fields of `WriteTSPoints`, columns to drop) the Rust code uses a
    sorted order.
  * `FatalOnError`'s PostgreSQL branches (wait 15 min on `too many connections`
    / `the database system is starting up`, then retry) are kept; the delay can
    be shortened with `DEVSTATS_PG_SETTLE_SECONDS` for tests.
  * The DB-backed tests need a PostgreSQL server and only run with
    `PG_DB=dbtest` (they create and drop `dbtest_<name>` databases); `test.sh`
    finds a server on `127.0.0.1:5432` or `:15432` automatically and skips
    them otherwise (`--skip-db` forces the skip).

* `structure`:
  * `structure.go` is transcribed statement for statement (399 DDL statements
    in the same order, same `GHA2DB_SKIPTABLE`/`GHA2DB_INDEX`/`GHA2DB_SKIPTOOLS`
    gating, the affiliation tables skipped in shared-affiliations mode) into
    `devstatscode::structure`; `GHA2DB_QOUT=1` therefore echoes the identical
    statement list. The tools pass (`gha_postprocess_scripts` seeding, the
    `util_sql/*.sql` scripts with the `_shared` substitution, the bounded
    `GHA2DB_POSTPROCESS_FROM/TO` range mode) follows the Go code path by path.
  * The Go⇄Rust tests run both binaries against a PostgreSQL server (databases
    `dbtest_structure_<scenario>_{go,rs}`) and compare exit code, stdout,
    `Error: '…'` stderr lines, database existence and a full schema/data
    snapshot (`information_schema` + `pg_dump --schema-only`) — including the
    interactive `(y/n)` prompt (`GHA2DB_MGETC` or stdin), the second
    indexes-only pass, idempotency, the real `../devstats/util_sql` scripts
    (copied into `compat/fixtures/structure/util_sql`) and every fatal path.
  * Only the run-time durations (`Time: 1.234s`) differ between the two
    binaries.

* `tags`:
  * `devstatscode::tags` is the port of `tags.go` (`Tags`/`Tag` yaml structure,
    `ProcessTag`); the binary mirrors `cmd/tags/tags.go` including the
    goroutine limiter (one worker per tag, at most `GetThreadsNum` running,
    synchronised through an unbuffered channel) and the `Final N threads join`
    / debug `threading:` lines.
  * The Go⇄Rust tests (`compat/fixtures/tags`) run both binaries on databases
    seeded with the real DevStats schema and a small dataset, using the real
    `metrics/shared/tags.yaml` + `*_tags.sql` from `cncf/devstats` and a
    test project exercising every yaml field (`other_tags` with and without
    normalisation, `limit`/`{{lim}}`, `{{exclude_bots}}`, `disabled`, the
    `/shared/` fallback, NULL columns, tags without values), plus
    `GHA2DB_SKIPTSDB`, `GHA2DB_DATADIR`, multi-threaded runs and the lock
    fallbacks (a reader holding the series table → `truncate` times out and
    `delete` is used; an exclusive lock → both warned, upserts wait). Every
    `t<series>` table is compared.
  * Deliberately **not** reproduced — Go's randomness: `WriteTSPointsBatch`
    iterates Go maps, so the order of the tag columns in `create table`, of
    the `create index` statements and of the resulting table columns changes
    from run to run in Go; Rust uses sorted order. Likewise the main thread's
    `threading: …` debug lines race the workers' `Synced tag …` lines in both
    implementations. The tests compare modulo these orders.

* `runq`:
  * `cmd/runq/runq.go` transcribed: `readfile:` parameters (`len ≥ 10`), the
    `qr` quick-range parameter (`PrepareQuickRangeQuery`), `{{range}}`,
    `{{rnd}}`, `explain` mode, `GHA2DB_DRY_RUN` (`Printf` vs `fmt.Println`
    depending on `debug < 0`), the framed ASCII table, `GHA2DB_CSVOUT` output
    through `devstatscode::gocsv` — a port of Go's `encoding/csv` `Writer`
    (quoting rules incl. the leading-space and `\.` cases, `\r\n` mode, the
    Go `writerTests` table as unit tests) — `Rows:`, `<csv> written` and
    `Time:` lines.
  * Every column is scanned as raw bytes like Go's `*[]byte` destination —
    `runq` prints exactly what lib/pq handed to Go: RFC3339Nano timestamps
    (`2012-07-01T00:00:00Z`, `0000-01-01T12:34:56Z` for `time`, session
    offset for `timestamptz`), `%g` floats (`1e+06`), `true`/`false`, NULL as
    empty, and everything else (numeric, interval, arrays, json, uuid, inet,
    `bytea`) as the server's text — including invalid UTF-8, which reaches
    stdout unchanged. Column widths are byte lengths and the padding is
    computed with Go's rune count (an invalid byte counts as one rune), so the
    frames match byte for byte.
  * The Go⇄Rust tests (`compat/fixtures/runq`) run both binaries on databases
    seeded with the DevStats schema plus a typed dataset (27 column types,
    103-column tables, artificial events, duplicated rows, NaN/infinity) using
    the real `util_sql/*.sql` and `metrics/shared/hist_commenters.sql` from
    `cncf/devstats` with their production parameters, plus purpose-written
    SQL exercising every code path (`readfile:`, `qr`, `{{rnd}}`, multi
    statement files, DML before/after a select, `explain`, dry run, CSV,
    bytea, unicode widths, syntax/ambiguity errors, missing files, unusable
    CSV path, no connection) and compare exit code, stdout bytes, `Error:`
    stderr lines, the CSV bytes and the affected tables.
  * Deviations: Go applies the `{{param}}` replacements in random (map)
    order — Rust uses the sorted order (only matters for parameters that are
    prefixes of each other, e.g. `{{a}}` and `{{ab}}`); Go's `ErrorType:`
    stderr lines are not reproduced; `GHA2DB_QOUT` echoes of `time.Now()`
    lack the `m=+…` monotonic suffix (see `pg`).

* `vars`:
  * `cmd/vars/vars.go` transcribed: `metrics/<project>/vars.yaml` (or
    `GHA2DB_VARS_YAML` / `GHA2DB_VARS_FN_YAML`, `./` in `GHA2DB_LOCAL` mode,
    `GHA2DB_DATADIR` otherwise, `lib.ReadFile`'s `/shared/` fallback) decoded
    with the yaml.v2 rules (`value: 007` stays `007`, `yes` stays `yes`,
    `disabled: yes` is a bool); per variable: `GHA2DB_EXCLUDE_VARS` /
    `disabled` skip, the `Incorrect variable configuration, skipping` check,
    `queries` (raw SQL, every column scanned as text, NULL → empty,
    `name:column:value:row:col` placeholders, duplicate names and unknown
    columns fatal), the command (`{{datadir}}`/`{{project}}` expansion, stdout
    and stderr merged like `CombinedOutput` — `devstatscode::exec::combined_output`
    — `TrimSpace`d; empty output keeps the yaml `value` and skips the
    replacements; failures print `Failed command: …` and are fatal with Go's
    `exit status N` / `executable file not found in $PATH` / `fork/exec …`
    wording), `loops_before` → `queries_before` → `replaces` (`[[from]]` with
    a previous variable, an environment variable `$NAME` or a `:literal`; a
    `:from` replaces raw text; results become variables) → `loops_after` →
    `queries_after`, then the `insert … on conflict(name) do update`
    (`value_s|i|f|dt`, filtered by `GHA2DB_ONLY_VARS` / `no_write`, skipped by
    `GHA2DB_SKIPPDB`) and all `GHA2DB_DEBUG` lines (`Variable Name '…', Value
    '…', Type '…', Command […], Replaces […], Queries: […], Loops: […],
    Disabled: …, Skip: …, NoWrite: …`, `Name '…', New Value '…', Type '…'`,
    `Skipping postgres vars write`).
  * The Go⇄Rust tests (`compat/fixtures/vars`) run both binaries in a
    devstats-like tree holding the real `all`, `kubernetes` and `prestodb`
    `vars.yaml`/`sync_vars.yaml` with the `docs/dashboards/*.md` and
    `partials/*.html` they read (the projects-health partial expands 253 × 76
    query cells over real `sprojects_health` rows for 12 projects plus
    synthetic ones for the remaining 247 series), and a test project covering
    every feature (all four types, upserts into pre-existing rows,
    `$ENV`/literal/chained replacements, `{{datadir}}` in the command itself,
    unicode, quoting, merged stderr, NULLs and non-text query columns, loop
    edge cases: empty/reversed ranges, unmatched markers, repeated blocks) and
    every fatal path (malformed yaml, replacement/query/loop definitions,
    undefined variable, failing/missing commands, bad `type`, unparsable
    values, unreachable server); they compare exit code, stdout, the `Error:`
    lines and the whole `gha_vars` table.
  * Deviations: the variable dump of a failed replacement (`defined: map[…]`)
    is printed in sorted order (Go: map order); queries whose placeholder
    keys prefix each other are replaced in sorted order too; command output
    and query values that are not valid UTF-8 are decoded lossily.
* `columns`
  * `cmd/columns/columns.go` transcribed: `metrics/<project>/columns.yaml` (or
    `GHA2DB_COLUMNS_YAML`, `metrics/columns.yaml` without a project, `./` in
    `GHA2DB_LOCAL` mode, `GHA2DB_DATADIR` otherwise, `lib.ReadFile`'s
    `/shared/` fallback; `GHA2DB_SKIPTSDB` only prints `Time:`) decoded with
    the yaml.v2 rules; phase one, per `{table_regexp, tag, column, hll}`
    config on a `GHA2DB_NCPUS` pool (`GHA2DB_ST` = one thread, in yaml order):
    `Ensure column config: &{…}` (hidden at `GHA2DB_DEBUG=-1`), the tag values
    from `select "<column>" from "<tag>" order by time asc` (`Warning: no tag
    values for …` when empty), the matching tables via `pg_tables … ~ $1`
    (`Warning: '&{…}': no table hits`), the current columns, the stale ones
    (`Need to delete N columns: […]`, `Deleted column "…"`; `time`, `series`,
    `period`, `all` and `none` are never deleted), the compaction described
    below and `alter table … add
    column if not exists "<value>" double precision|hll` (`Added column`) —
    failures go through `HandleRowIsTooBig` → `DropLeastUsedCol` (`Table 't'
    has N column(s)…`, `Two least used columns are: …`, `Dropped 'a' and 'b'…`;
    fewer than 80 candidate columns: nothing dropped) with the three-trial
    `Give up 'mass add columns' after 3 trials`; the `Ensure columns(N): … -->
    […]`/`Ensure N columns in '…'`, `Current columns(N): … --> […]`/`Currently
    N columns in '…'`, `Tables:`/`Columns:`/`HLLs:` (debug > 1) and `Cfg:
    map[…]` (debug > 0) lines; phase two, per table: `update "t" set "c" =
    0.0|hll_empty(), …` (`Mass updated "t", columns: N, took: …`) and `alter
    table "t" alter column "c" set not null, alter column "c" set default
    0.0|hll_empty(), …` (`Altered "t" defaults and restrictions, …`) with the
    same retry/give-up handling (`Error handle row is too big mass alter
    defaults: pq: column "…" contains null values`).
  * Compaction (`lib.CompactTable` / `pg::compact_table`, called for every
    table between the drops and the adds): PostgreSQL never reuses the
    attribute slot of a dropped column and a table can use at most 1600
    slots, so a series table whose tag values keep changing finally refuses
    new columns (`tables can have at most 1600 columns`). A table that uses
    at least `GHA2DB_COLUMNS_COMPACT_SLOTS` slots (default 1300, `0` switches
    compaction off, a negative value keeps the default, not a number is
    fatal) and has dropped columns is rebuilt with only its live columns:
    one transaction, `lock table … in access exclusive mode` with a 15 s
    `lock_timeout`, the slots counted again under the lock, `create table
    "devstats_compact_<md5(table)>"."t" (like public."t" including all
    excluding indexes)` (under its final name, so generated constraint names
    stay the same), `insert … select *`, row count check, `drop table`,
    `alter table … set schema public`, `drop schema`, then the primary
    key/unique constraints, the other indexes and the privileges re-created
    from the definitions read before, and the whole definition (columns,
    constraints, indexes, owner, privileges, …) compared with the one
    captured before; `analyze` after the commit. Output: `Compacting 't'
    table: N attribute slots (D dropped, L live), threshold T` and
    `Compacted 't' table: R rows, N -> L attribute slots`. Compaction never
    fails the tool: a lock that is not granted in time, a table that is not
    a plain series table (not owned by the connected role, partition or
    inheritance, tablespace or storage options, triggers, rules, dependent
    views, foreign keys, exclusion or not validated constraints, identity or
    generated columns, sequences, extended statistics, column privileges,
    privileges granted by another role, row security, replica identity,
    publication, special indexes, comments, security labels, extension
    member), a rebuilt table that would not match the original or any error
    roll everything back and print one `Warning: cannot compact 't' table (N
    attribute slots, D dropped): <reason>`; the table stays as it was and
    the columns are added as before. One table is rebuilt at a time in a
    process.
  * The Go⇄Rust tests (`compat/fixtures/columns`) run both binaries against a
    seeded database (tag tables with unicode, quotes, NULLs, a 104-value tag;
    series tables missing, having and having stale columns; three "row is too
    big" tables whose rows are within a few bytes of PostgreSQL's 8160-byte
    heap-tuple limit so that adding a hundred `double precision` columns
    fails and triggers the drop-least-used / give-up paths) with the real
    `shared`, `all` and `kubernetes` yamls plus a test project covering every
    debug level, `GHA2DB_ST`/multithreaded runs, re-runs (idempotence),
    `GHA2DB_QOUT`, `GHA2DB_SKIPTSDB`, `hll` columns, the `/shared/` fallback,
    `GHA2DB_DATADIR`, the compaction (a table at and below the threshold,
    `0`, a negative and a non-numeric setting, the default threshold with a
    table at 1600 slots — which cannot get its columns without it —, several
    tables single- and multithreaded, one table behind two configs, tables
    that are refused, `hll` columns, the `GHA2DB_QOUT` echo of every
    statement, a lock held by another session) and every fatal path (missing
    tag table/column, NULL tag value, invalid regexp, missing/malformed yaml,
    unreachable server); they compare exit code, stdout as a multiset of
    lines plus the exact order of the single-threaded first phase, the
    `Error:` lines, the whole schema and data of every table and the catalog
    (attribute slots in use and dropped, constraints, indexes, owner and
    privileges of every table, no scratch schema left).
  * Deviations: the second phase visits the tables, and lists the columns in
    its `update`/`alter table` statements, in sorted order (Go: map order) —
    visible only in the `GHA2DB_QOUT` echo and the line order. The
    `pg_catalog.pg_tables … ~ $1` lookup of the first phase has `order by
    tablename` on both sides (bug 48: without it the table order followed the
    catalog's physical row order, which differs between databases). `hll` columns
    need the `hll` extension installed in the server (not available as a
    FreeBSD package — built from `citusdata/postgresql-hll`); without it both
    implementations report `Error handle row is too big add column X/hll: pq:
    type "hll" does not exist` and the tests check that path instead.
* `devstats`
  * `cmd/devstats/devstats.go` transcribed: `projects.yaml` (`GHA2DB_PROJECTS_YAML`,
    `./` in `GHA2DB_LOCAL` mode, `GHA2DB_DATADIR` otherwise, no `/shared/`
    fallback) decoded with the yaml.v2 rules into `devstatscode::projects`
    (`AllProjects`/`Project`, `GetProjectsList` with `disabled`,
    `GHA2DB_PROJECTS_OVERRIDE` and `ONLY`); `GHA2DB_CHECK_PROVISION_FLAG`
    (`provisioned` in every project's `gha_computed`: `No '<db>' database,
    missing provisioning flag`, `Missing provisioned flag on '<db>' database…`,
    `Not all databases provisioned, pending: N, exiting`);
    `GHA2DB_CHECK_RUNNING_FLAG` (`Running flag on '<db>' set, age <d>, maximum
    allowed age: <GHA2DB_MAX_RUNNING_FLAG_AGE>` then `set, exiting` or
    `expired, removing…`/`force removed`, `No '<db>' database, cannot check
    running flag`); `GHA2DB_SET_RUNNING_FLAG` (`devstats_running` inserted in
    every database and cleared at the end — with the `Setting/Set/Deleting/
    Cleared running flag` debug lines, the `Failed to clear running flag on
    <db>: <err>, retrying after N seconds` retry loop and `Not all databases
    present, missing: N, exiting`); the PID file `/tmp/<GHA2DB_PID_FILE_ROOT>.pid`
    (`Another \`devstats\` instance is running, PID file '…' exists, exiting
    (not an error)`, `GHA2DB_SKIP_PIDFILE`, fatal `remove …: no such file or
    directory` when it disappeared); `get_repos` with
    `GHA2DB_PROCESS_REPOS=1 GHA2DB_FETCH_COMMITS_MODE=0|2` (unless
    `GHA2DB_GETREPOSSKIP`; `Updating git repos for all projects`, `Updated git
    repos, took: …` / `Error updating git repos (took …): …` on stdout and
    time-stamped on stderr); `ClearOrphanedLocks`; per project (`sync_probabilty`
    → `Skipping #N name`) `gha2db_sync` with `GHA2DB_PROJECT`, `PG_DB`,
    `ENV_SET=1` and the project's `env` (`Syncing #N name`, `Synced name,
    took: …` / `Error result for name (took …): …`, the sync of the next
    project continues); `GHA2DB_WEBSITEDATA` → `website_data` (`Generating…`,
    `Generated website data, took: …` / `Error generating website data (took
    …): …` on stdout and `Error generating website (took …)` — sic — on
    stderr); `Synced all projects in: …` / `There were sync errors, took: …`.
    Commands are `./`-prefixed with `GHA2DB_LOCAL_CMD`, found in `$PATH`
    otherwise, and run through the ported `ExecCommand` (`GHA2DB_CMDDEBUG`
    piping, captured output printed on failure, `exit status N`).
  * The Go⇄Rust tests (`compat/fixtures/devstats`, the real
    `cncf/devstats` `projects.yaml` included) run both binaries in a scratch
    "checkout" with fake `get_repos`/`gha2db_sync`/`website_data` scripts that
    record their arguments and environment (and whether the PID file names
    their parent) against per-project scratch databases holding
    `gha_computed` flag rows; they cover plain syncs and ordering, project
    `env` merging (including values overriding `GHA2DB_PROJECT`), disabled
    projects, `GHA2DB_PROJECTS_OVERRIDE`, `ONLY`, `sync_probabilty` 0/1,
    projects sharing an `order`, custom/missing/malformed/empty yaml, the real
    yaml (254 enabled projects; the three `0.99` ones excluded from the
    comparison), `get_repos`/`website_data`/per-project failures,
    `GHA2DB_FETCH_COMMITS_MODE`, `GHA2DB_CMDDEBUG`, `GHA2DB_DATADIR` + `$PATH`
    mode, every provision/running/set-flag path (fresh, expired, negative age,
    missing database), the PID file paths, orphaned-lock clearing and an
    unreachable server; compared: exit code, stdout (durations, database
    names and the flag age masked), the program's stderr lines (time stamp
    masked) and `Error:` lines, the recorded invocations and the final
    `gha_computed` rows.
  * Deviations: the stderr time stamp prints the zone as `+0200 +0200` (Go:
    `+0200 CEST`; masked in the tests); Go's `ErrorType:` lines and stack
    traces of fatal errors are not reproduced; the deferred PID-file removal
    error is reported after the running flags are cleared in both, but Go
    prints its fatal report during the panic unwinding (interleaving with
    stdout differs only when both streams go to the same terminal).

* `hide_data`
  * `cmd/hide_data/hide_data.go` transcribed. Without arguments: the SHA1s of
    `hide/hide.csv` (current directory, then `GHA2DB_DATADIR/hide/hide.csv`;
    `sha1` header rows skipped, missing file = nothing to hide) are
    anonymized in every enabled project database of `projects.yaml`
    (`Processing databases: [db1 db2 …]`): one worker per (database, SHA1)
    pair — `GHA2DB_NCPUS`/`GHA2DB_ST` bounded — opens its own connection and
    runs `update <table> set <column> = 'anon-<sha1>' where
    encode(digest(<column>, 'sha1'), 'hex') = '<sha1>'` (pgcrypto) for the 39
    (table, column) pairs of the Go table (`gha_actors.login/name`,
    `gha_actors_emails.email`, …, `gha_issues_events_labels.actor_login`;
    `gha_issues.dup_actor_login` is listed twice like in Go), reporting `DB:
    <db>, table: <t>, column: <c>, sha: <sha1>, updated N rows` for every
    statement that changed rows. With arguments: the SHA1 of every (trimmed)
    argument is added to `./hide/hide.csv` (`Skipping '<arg>', SHA1 '<sha1>' -
    already added` for known ones; the file is only rewritten — header `sha1`
    plus one SHA1 per line — when something new was added; it is always
    written to the current directory, even when it was read from
    `GHA2DB_DATADIR`).
  * The Go⇄Rust tests (`compat/fixtures/hide_data/schema.sql` — every
    anonymized table with the column types of `structure` and pgcrypto)
    cover the file mode (new/known/trimmed/empty/special-character arguments,
    an untouched file when nothing is new, `GHA2DB_DATADIR` fallback for
    reading while writing to the current directory, blank lines and missing
    header, two-column files, a wrong field count, a missing `hide/`
    directory) and the database mode (every column against seed rows with
    hidden, visible, NULL, multi-row, multi-column and already-anonymized
    values; `GHA2DB_ST`/`GHA2DB_NCPUS`, `ONLY`, disabled projects and
    `GHA2DB_PROJECTS_OVERRIDE`, projects sharing an `order`, `GHA2DB_DATADIR`
    mode, custom/missing/malformed/empty yaml, the real `cncf/devstats`
    `projects.yaml` (254 databases in order), no/empty/non-matching hide
    file, empty databases, idempotency, `GHA2DB_QOUT`, a missing database, a
    database without pgcrypto and an unreachable server); compared: exit
    code, stdout as a set of lines (the Go tool reports from concurrent
    workers walking a randomly ordered map — the Rust port walks the SHA1s
    sorted), `PqError:`/`Error:` stderr lines and every table of every
    database afterwards.
  * Deviations: the SHA1s are processed (and written to `hide/hide.csv`) in
    sorted order instead of Go's random map order; Go's `ErrorType:` lines and
    stack traces of fatal errors are not reproduced; yaml syntax error
    wording differs (yaml.v2 vs the Rust decoder).

* `website_data`
  * `cmd/website_data/website_data.go` transcribed. Reads `projects.yaml`
    (`GHA2DB_LOCAL` → `./projects.yaml`, else `GHA2DB_DATADIR`), writes
    `projects.json` (`{"projects": [{"name", "title", "status", "repo",
    "dashboardUrl" (`https://<name>.<hostname>`, `k8s.` for `kubernetes`),
    "dbDumpUrl" (`https://<hostname>/<db>.dump`), "projectVersion" (the
    trimmed stdout of `last_tag.sh`/`./git/last_tag.sh` run on
    `GHA2DB_REPOS_DIR/<main_repo>` with `GIT_TERMINAL_PROMPT=0`, `-` when the
    project has no `main_repo`)}, …]}` for every enabled project in `order`)
    and then, for every project — concurrently (`GHA2DB_NCPUS` workers) or
    sequentially (`GHA2DB_ST`: `Using single threaded version`) — connects to
    the database **named after the project** (`kubernetes` → `gha`, `all` →
    `allprj`), runs 44 queries (24 hourly, 7 daily and 4 weekly commit
    buckets, the last month's commits, contributors/contributions/companies
    of the discussion window, star deltas for a month/quarter/year, current
    stars, open issues; bots from `util_sql/exclude_bots.sql` excluded) and
    writes `<name>.json` (`{"timestamp", "commits": {"day": [24], "week":
    [7], "month": [4]}, "totals": {"month": {"commits", "stars", …},
    "quarter": {…}, "year": {…}}}`) into `GHA2DB_JSONS_DIR` (`jsons/`);
    `Generated website data in: <duration>` at the end. Output is Go's
    `MarshalIndent` layout (2-space indent, `\u0026`/`\u003c`/`\u003e` HTML
    escapes, no trailing newline, RFC3339Nano timestamps in the local zone).
  * The Go⇄Rust tests (`compat/fixtures/website_data/schema.sql` — the four
    queried tables with the column types of `structure` — and a copy of the
    real `util_sql/exclude_bots.sql`) cover the projects file (order, disabled
    projects, `ONLY`, `GHA2DB_PROJECTS_OVERRIDE`, duplicate `order`, the
    `kubernetes`/`all` database mapping, HTML characters in titles, a project
    version from a tag script/`GHA2DB_LOCAL_CMD`/a failing script/no
    `main_repo`, `GHA2DB_REPOS_DIR`, `GHA2DB_DATADIR`, custom/missing/empty
    yaml), the statistics (seeded commits, texts, forkees and issues at
    bucket boundaries, bots, no forkees at all, empty databases, several
    projects with different data, `GHA2DB_ST` and up to 4096 workers,
    `GHA2DB_JSONS_DIR`, an existing/missing output directory, `GHA2DB_QOUT`
    query echo, a missing database, a missing `exclude_bots.sql`, an
    unreachable server); compared: exit code, stdout as a multiset of lines
    (durations, paths and the `GHA2DB_QOUT` time argument masked, banner
    first and `Generated website data in:` last), `Error:`/`PqError:` stderr
    lines, and `projects.json` plus every `<project>.json`: same file names,
    semantically equal contents (`timestamp` checked for Go's RFC3339Nano
    format and the same UTC offset, then masked) and byte-identical
    formatting once the random Go key order is normalised.
  * Deviations: JSON object keys are emitted in sorted order (Go's
    `jsoniter.MarshalIndent` of a map iterates randomly — the files are
    semantically identical); the per-project files are written in
    `projects.yaml` order in the multi-threaded mode too (Go's is the order
    in which the workers finish); Go's stack traces of fatal errors are not
    reproduced.

* `webhook`
  * `cmd/webhook/webhook.go` transcribed on top of `devstatscode::http` — a
    small `net/http`-compatible server (`ServeMux` semantics: exact/subtree
    patterns, `301`/`307` redirects to the cleaned path, `404 page not found`,
    `*`/`CONNECT` handling; `Date`/`Content-Length`/`Connection` headers,
    HTTP/1.0 and keep-alive, chunked bodies, `Expect: 100-continue`,
    `417`/`400`/`501`/`505` errors with Go's exact status lines and bodies —
    verified byte-for-byte against Go 1.27 on some 60 edge-case requests),
    `devstatscode::gourl` (`url.QueryUnescape`, `ParseQuery`,
    `PostFormValue`) and `devstatscode::httpclient` (`ureq`, used for the
    Travis public key). `GHA2DB_PROJECT_ROOT` is required (`You need to define
    reposiory path via GHA2DB_PROJECT_ROOT=/path/to/repo <argv0>`, exit 0);
    listens on `GHA2DB_WHHOST` (`127.0.0.1`) + `GHA2DB_WHPORT` (`:1982`, a
    missing `:` is prepended) and serves `GHA2DB_WHROOT` (`/hook`); prints
    `WebHook processing event <remote> at <time>`, the config line and the
    `WebHook: repo/branch/status/type/result/author/message` lines with Go's
    `%v` formatting of the allowed lists. Without
    `GHA2DB_SKIP_VERIFY_PAYLOAD` the Travis `Signature` header is verified
    with the key from `https://api.travis-ci.org/config` (SHA1 PKCS#1 v1.5 —
    `rsa`/`sha1`/`base64`); a payload is deployed when the repository is
    `cncf/devstats` or `cncf/devstatscode`, and branch/status/type/result are
    in `GHA2DB_DEPLOY_BRANCHES/STATUSES/TYPES/RESULTS` (defaults `master`,
    `Passed,Fixed`, `push`, `0`), otherwise `401 {"message": "webhook:
    webhook: skipping deploy …"}` (the doubled prefix is Go's). Deploys run
    in `GHA2DB_PROJECT_ROOT` (`chdir` error → 401) after waiting for another
    instance's `/tmp/webhook.pid` (up to 3800 s, `Another `webhook` instance
    was running, waited N seconds`): `git checkout <branch>`, `git pull`,
    `make`, `make install` (`make` is skipped for `devstatscode`), and with
    `[deploy]` in the commit message (unless `GHA2DB_SKIP_FULL_DEPLOY`)
    `./devel/deploy_all.sh` with `FROM_WEBHOOK=1` after checking `PG_PASS`
    (`environment variable PG_PASS must be set`). Failing commands answer
    `401 {"message": "webhook: exit status N"}` after `ExecCommand`'s
    stdout/`STDERR:`/`Command, arguments, environment:` dump, success is
    `200 {"message": "ok"}` after `WebHook: deployed via 'make install' in
    <duration>`; removing the PID file under a running deploy is a handler
    panic (`http: panic serving <addr>: stacktrace: …`, the connection is
    closed) and the server keeps serving, exactly like Go's recovered panic.
  * The Go⇄Rust tests start both servers on free ports with fake `git`,
    `make` and `devel/deploy_all.sh` scripts (recording arguments, working
    directory, `FROM_WEBHOOK`, `PG_PASS`, whether the PID file exists; each
    can be made to fail) and compare every response byte-for-byte (`Date`
    masked), stdout (durations/addresses masked), the `webhook:` stderr
    lines, the recorded commands and the PID file: successful deploys of
    both repositories (Unicode commit messages, `[deploy]` with/without
    `PG_PASS`, `GHA2DB_SKIP_FULL_DEPLOY`, `GHA2DB_WHROOT`/custom allowed
    lists, a port without `:`), every reason to skip, a failing `git`
    (`exit status 3` + captured output), a failing `deploy_all.sh`
    (`Environment Override` map), a missing `make`, a nonexistent project
    root, waiting for another instance, the PID-file-removed panic, bodies
    shorter than `payload=`/invalid escapes, jsoniter-style decoding
    (case-insensitive keys, `null`s, a wrong type — wording masked),
    routing (`/hook/`, `/x/../hook`, `/HOOK`, query strings, `HEAD`, a `/`
    root pattern), the wire (missing/malformed `Host`, `HTTP/9.9`, chunked,
    HTTP/1.0 with and without keep-alive, `Expect: 100-continue`, two
    pipelined requests), check-payload mode (dead Travis endpoint) and a bind
    failure.
  * Deviations: JSON decoding error *wording* is `serde_json`'s instead of
    jsoniter's (both `401 {"message": "webhook: …"}`); Go's `ErrorType: …`
    stderr lines and stack traces are not reproduced; Go's `FatalOnError`
    sleeps 15 minutes on `cannot assign requested address` (the tool would
    then exit 0) — the Rust tool exits 2 at once; resolver errors say `lookup
    X: no such host` without Go's `on 127.0.0.53:53` suffix; request bodies
    are read before the handler runs (Go reads lazily — only observable as
    a `100 Continue` that Go does not send when the Travis key fetch fails
    first); multipart form bodies are not parsed (Travis sends
    `application/x-www-form-urlencoded`). Note that `api.travis-ci.org` is
    gone, so the signature verification mode cannot succeed with either
    implementation today.
* `sqlitedb`
  * `cmd/sqlitedb/sqlitedb.go` on `rusqlite` (bundled SQLite, the counterpart
    of `mattn/go-sqlite3`): export (`sqlitedb grafana.db` → `sqlite/<slug>.json`
    for every `dashboard` row, pretty-printed), import (`sqlitedb grafana.db
    <json>…` — new uids are inserted with the Go tool's exact column values,
    known uids are compared by title, slug and pretty-printed data, updated
    with a `<json>.was` snapshot of the previous data, tags synchronised in
    `dashboard_tag`, the original file backed up once as `<db>.<UnixNano>`
    before the first change) and delete (`sqlitedb grafana.db 1,2,3` — exactly
    one extra argument whose comma-separated items all pass `strconv.Atoi`,
    so `sqlitedb db 5` deletes uid 5 while `sqlitedb db 1,,2` tries to import a
    file named `1,,2`). All messages, the `GHA2DB_QOUT` query echo (`%+v` of
    the arguments including `time.Now()` with its `m=+…` monotonic part, no
    argument line for argument-less statements) and the `GHA2DB_DEBUG` 1/2
    dumps (`%+v` of `dashboardData` is its `String()`) are reproduced, as are
    go-sqlite3's timestamp binding (`2006-01-02 15:04:05.999999999-07:00`),
    `database/sql`'s error texts and go-sqlite3's `: <os error>` suffix on
    `unable to open database file` (recovered by replaying SQLite's `open(2)`
    sequence, since rusqlite appends the path instead). Dashboard JSONs are
    decoded like jsoniter into the `{title, uid, tags}` struct
    (case-insensitive keys, `null` → zero values, wrong types fatal).
  * Tests: 36 Go⇄Rust scenarios on databases built from the real Grafana
    schema (`compat/fixtures/sqlitedb/schema.sql`) seeded with four real
    Prometheus dashboards: export (also of an empty DB, without the `sqlite/`
    directory, with a missing/garbage/directory database path), import into
    an empty database, unchanged re-import (no backup, no `.was`), the real
    `import_jsons_to_sqlite.sh` scenario (title→slug change, tags change,
    panel change, unchanged and brand-new dashboards; also with `GHA2DB_DEBUG`
    1/2 and `GHA2DB_QOUT`), jsoniter decoding quirks, inconsistent `dashboard`
    rows, failures (missing/invalid JSON, wrong JSON types, duplicate uid among
    the JSONs, duplicate new uid / existing title hitting the unique indexes,
    read-only database, missing database or database directory), delete mode
    (comma lists, single numeric argument, `strconv.Atoi` edge cases such as
    `+68`, `-5`, ` 5`, int64 overflow) and an export→import round trip.
    Compared: exit code, stdout (durations, backup names and `time.Now()`
    masked; as a sorted multiset where Go walks a map), the `Error:` lines,
    every `dashboard` row and the `(dashboard_id, term)` tag set, the exported
    files, `.was` snapshots and backups (which must equal the original file).
    Building the Go reference binary needs cgo (a C compiler).
  * Deviations: tags are inserted/deleted and updates are processed in sorted
    order (Go: random map order — only the interleaving of the messages and
    the `dashboard_tag.id` values differ); jsoniter's error wording for
    invalid JSON is not reproduced (exit code and stream are).
* `merge_dbs`
  * `cmd/merge_dbs/merge_dbs.go` transcribed: `GHA2DB_INPUT_DBS` (or `-all-`
    expanded from `projects.yaml` — enabled projects whose trimmed `shared_db`
    equals the output DB, sorted by `order`/name/db and deduplicated, with
    `SKIP_DBS` and `IGNORE_NO_DB=1` pinging each DB and skipping the missing
    ones) merged into `GHA2DB_OUTPUT_DB` table by table in two passes
    (`gha_actors` — only without `GHA2DB_AFFILIATIONS_DB` —, `gha_events`,
    `gha_issues`, `gha_labels`, `gha_payloads` split on `id > 0` / `id <= 0`);
    `ONLY_TABLES`/`SKIP_TABLES`; `MERGE_DT_FROM`/`MERGE_DT_DROM` (five Go
    `time.Parse` layouts emulated, the per-table date column / `event_id in
    (select …)` mapping and the "no merge date mapping" notices); row mode
    (positional `insert … values($1…)`, unique violations counted as
    collisions, any other server error prints `Failing values:` with Go's
    `%+v` of the scanned values — driver timestamps `+0000 +0000`, `<nil>`,
    raw `numeric`/`text[]`/`jsonb` bytes as `[49 46 53]` — then dies) and
    `USE_BATCH` mode (`insert … values (…),(…) on conflict do nothing`,
    `BATCH_SIZE` clamped to [2, 1000] and capped at 65535 parameters per
    statement — 70-column `gha_pages` → 936 rows —, `RowsAffected` counting),
    `PARALLEL` ∈ [1, 16] worker threads per pass, `lib.ProgressInfo`
    reports, the `PqError:`/`DURABLE_PQ` behaviour of `FatalOnError` and the
    closing `Consider running './devel/remove_db_dups.sh'…` hint.
  * `GHA2DB_QOUT` echoes are byte-identical (lib/pq's `FormatRawBytes` for
    byte arguments, `(null)` for NULLs, the driver's nameless zone for
    timestamps read from a DB vs `+0000 UTC` for the parsed `MERGE_DT_FROM`).
  * Go⇄Rust tests: `cmd/merge_dbs/tests/compat.rs` — 2/3 generated input DBs
    (`compat/fixtures/merge_dbs/schema.sql`, the 32 merged tables including
    the key-less `gha_issues_events_labels`/`gha_texts` and the wide
    `gha_pages`, plus the never merged `gha_companies`) with overlapping keys,
    negative ids, NULL variants and raw-bytes columns; empty, pre-seeded and
    column-mismatched output DBs; `-all-` mode with a `projects.yaml`
    (blank-padded `shared_db`, duplicate DBs, disabled/overridden projects,
    missing DBs with and without `IGNORE_NO_DB`, `SKIP_DBS`, no matching
    projects, missing/invalid yaml); date filter formats and errors; table
    filters and their fatals; batch sizes, caps and clamps; `PARALLEL`
    clamps; missing input/output DBs; `DURABLE_PQ`; `GHA2DB_QOUT`. Compared:
    exit code, stdout (durations, DB names and the banner time masked; sorted
    when `PARALLEL` > 1), `Error:`/`PqError:` stderr lines and every table
    of the output database.
  * Deviations: with several unknown `ONLY_TABLES`/`SKIP_TABLES` entries Go
    names a random one (Rust the alphabetically first); the interleaving of
    the per-table messages with `PARALLEL` > 1 is scheduling dependent on
    both sides; yaml syntax error wording (yaml.v2 vs the Rust decoder).
* `reconcile_dbs`
  * `cmd/reconcile_dbs/reconcile_dbs.go` transcribed (both written together,
    2026-09): pulls the GitHub events (and their event-scoped rows) that the
    peer DevStats database(s) have for the repositories this database tracks
    but this database lacks — the GH Archive feed is common, the API restores
    (`ghapi2db`, `get_repos` orphan commits) differ per database. Modes:
    project (`PG_DB` → its `shared_db` from `projects.yaml`, project found by
    `GHA2DB_PROJECT` or `psql_db`), shared (`PG_DB` is the `shared_db` of
    enabled projects — all their `psql_db`, ordered by `order`/name,
    unavailable ones skipped), explicit (`GHA2DB_RECONCILE_DBS=a,b`).
    Scope: repositories in both `gha_repos`, narrowed by the target
    project's own `gha2db` ingestion rules read from `projects.yaml`
    (`command_line` org/repo lists or `regexp:` patterns, the project's
    `GHA2DB_EXCLUDE_REPOS` and `GHA2DB_EXCLUDE_ORGS`, `GHA2DB_EXACT`, actors
    filter — `RepoHit` /
    `ActorHit` on a fresh Ctx with the project's `env` applied unless
    `ENV_SET`; reported as the `filter:` header line and per-source
    `filtered out N event(s) …` lines). The filter is the shared
    `lib.ProjectFilter` (`project_filter.go` /
    `devstatscode::project_filter`, also used by the `ghapi2db` repository
    events feed): `GHA2DB_RECONCILE_HIST=1` switches it to the project's
    `hist_command_line` (the widest org/repo scope the project ever had,
    every organisation and repository it tracked at any time, projects.yaml
    2026-09) and falls back to `command_line` when a project has none — the
    `filter:` line says `(historical rules)` or `(historical rules: none,
    using command_line)`; window `GHA2DB_RECONCILE_RANGE`
    (interval, default `90 days`); native ids (`0 < id < 2^48`) and synthetic
    orphan pushes (`id < 0`), artificial ids (`>= 2^48`) only with
    `GHA2DB_RECONCILE_ARTIFICIAL=1`. Stateless idempotency via per
    (repo, day) digests (count, sum of ids) — only the source's differing
    buckets are diffed by id, so a second run copies nothing. Per batch (one
    target transaction): orphan pushes whose commits already exist are
    skipped, `gha_events` + payloads/commits/roles/issues/PRs/labels/
    comments/reviews/… are copied with `insert … on conflict do nothing`,
    the referenced `gha_repos` (repo groups left to `structure`), `gha_orgs`,
    `gha_labels` and — without `GHA2DB_AFFILIATIONS_DB` — `gha_actors` too,
    the copied pushes take over the commits of the synthetic orphan events
    (emptied ones removed, `is_distinct` recomputed) and the targeted
    postprocess (`util_sql/postprocess_{texts,labels,issues_prs}_ids.sql`)
    runs for the affected events. `GHA2DB_RECONCILE_DRY_RUN=1`,
    `GHA2DB_RECONCILE_SKIP_DBS=a,b`; `gha2db_sync` runs it (non-fatally)
    after `ghapi2db` and before `structure` unless `GHA2DB_RECONCILESKIP`
    (Ctx `SkipReconcile`).
  * One activity, one event (2026-12-04): a missing native event whose
    activity the target already holds as a restored event is not copied
    (line `skipped N native event(s) already restored in the target`) — the
    artificial event a `ghapi2db` restore pass stored for the same comment,
    review, fork, release or issue/pull request opening or closing (the
    rule and the ids of the gha2db OpenDigger pass, lib `ArtificialTwinID`),
    or, for a push that has no commits in the source, a restored push that
    holds its head commit. Pushes with commits keep the takeover. Before,
    such a native event was copied next to the restored one and the same
    comment, review or opening counted twice (the two sides restore at
    different times, so one often has the native event and the other the
    restored one). Cases `natives_already_restored_*` and
    `every_native_already_restored_leaves_nothing_to_copy`.
  * Go⇄Rust tests: `cmd/reconcile_dbs/tests/compat.rs` — 42 cases on scratch
    source/target databases (`compat/fixtures/structure/full_structure.sql`
    schema, deterministic seeded world, see
    `compat/fixtures/reconcile_dbs/README.md`): explicit, project and shared
    modes with `projects.yaml` (disabled/overridden projects, ghost DBs),
    idempotent second runs, dry run, artificial events, window ranges, two
    sources, orphan skipping, commit takeover, project org/repo/regexp/
    exclude/actor filtering (with `ENV_SET`, in project, shared — the shared
    database's own project rules, also with `GHA2DB_PROJECT` naming a child —
    and explicit modes, dry run, no owning project, historical rules with
    `GHA2DB_RECONCILE_HIST` — on/off, project without `hist_command_line`,
    repo and regexp forms), empty sources, missing
    databases/yaml, invalid ranges, `GHA2DB_CTXOUT`. Compared: exit code,
    stdout (`since <ts>`, failing-query argument echoes and durations
    masked), `Error:`/`PqError:` stderr lines and every table of the target
    database.
  * Deviations: none known.
* `gha2db_sync`
  * `cmd/gha2db_sync/gha2db_sync.go` transcribed: the per-project arguments
    (`GHA2DB_PROJECT` looked up in `projects.yaml` — `GHA2DB_PROJECTS_YAML`,
    `GHA2DB_DATADIR` unless `GHA2DB_LOCAL`), `GHA2DB_LOCAL_CMD` (`./`
    prefixed sub-commands), `GHA2DB_PROJECTS_COMMITS`, the `ClearDBLogs`
    call, the `gha_parsed`/`gha_events` max-date probe (`GHA2DB_STARTDT`,
    `GHA2DB_DEFAULT_START_DATE`) and the `gha2db` → `get_repos` (with
    `GHA2DB_PROCESS_COMMITS`/`GHA2DB_PROCESS_REPOS`) → `ghapi2db` →
    `reconcile_dbs` (non-fatal, `GHA2DB_RECONCILESKIP` skips it) →
    `structure` (`GHA2DB_SKIPTABLE`… env) → `vars` chain (`GHA2DB_SKIPPDB`
    skips it), the first-sync-after-a-day-boundary gate on `tags`,
    `annotations` and `columns` (`GHA2DB_SKIP_TAGS/ANNOTATIONS/COLUMNS`,
    `GHA2DB_RUN_COLUMNS`), `GHA2DB_RESETTSDB`/`GHA2DB_RESETRANGES`,
    `GHA2DB_TSDB_PROJECT`, the quick ranges / TS range computation and the
    `metrics.yaml` (`GHA2DB_METRICS_YAML`, `/shared/` fallback) driven
    `calc_metric` invocations: `periods` × `aggregate` with `skip`,
    `ComputePeriodAtThisDate` (calendar boundary crossing between the last
    `sevents_h` hour and the sync start, `gha_computed` success markers
    written by `calc_metric` — a missing marker recalculates time series
    from the previous period start, `PreviousPeriodStart` —,
    `GHA2DB_COMPUTE_ALL`, `GHA2DB_FORCE_PERIODS`
    keyed by the bare period, `always_recalc`),
    `annotations_ranges`, `add_period_to_name`, `multi_value`, `escape_value_name`,
    `desc`, `series_name_map`, `drop:` (`GHA2DB_ENABLE_METRICS_DROP`), the
    `env:` map with the `[a-z]+:` period-conditional keys, `GHA2DB_SKIP_RAND`
    (metric shuffling), `GHA2DB_EXCLUDE_METRICS`/`GHA2DB_ONLY_METRICS` and
    project exclusions, `GHA2DB_ALLOW_METRIC_FAIL`/`allow_fail`/
    `wait_after_fail` and the histogram jobs collected and run at the end —
    `GHA2DB_ST`/`GHA2DB_NCPUS`/`GHA2DB_MAX_HIST` threads —, `GHA2DB_ONLY_ENV`,
    the closing `Time:` line.
  * Late data (`GHA2DB_LATE_DATA_HOURS`, default 48, `0` = off; not with
    `GHA2DB_STARTDT_FORCE`): events and commits are added to hours whose
    time series are already calculated — by `gha2db` with a late GH Archive
    or OpenDigger hour (OpenDigger delivers pushes, branch events and review
    comments up to about 33 hours late), `get_repos`, `ghapi2db`,
    `reconcile_dbs`. After `structure` the sync compares, for each of the
    last 48 calculated hours, the `gha_events` and `gha_commits` rows the
    hour holds with what its time series were calculated from: for the
    events the point of the hourly events series (`sevents_h`, only for the
    default `GHA2DB_LASTSERIES`; so rows added by a sync that failed before
    its metrics, or outside a sync, are found too), otherwise and for the
    commits the counts taken before the tools. The oldest hour that differs
    is stored as the `gha_computed` marker `late_data` (`Late data: N already
    calculated hour(s) changed since their time series were calculated, the
    oldest is <hour>`). Time series (not histograms, tags, annotations or
    columns) that would start at the newest calculated hour start at the
    oldest marker instead, at most 48 hours back (`Late data: time series are
    calculated from <hour> instead of <hour>`); their daily, weekly, …
    periods are due when their boundary lies after that start; `start_from`
    and `last_hours` limit it like the regular start. The marker is removed
    after the metrics. It stays when the sync fails before that, when a time
    series metric was allowed to fail, and in `GHA2DB_ONLY_METRICS`/
    `GHA2DB_SKIP_METRICS` runs; `GHA2DB_RESETTSDB` removes it without using
    it, `GHA2DB_FORCE_PERIODS` leaves it alone, `GHA2DB_SKIPPDB` uses it
    without comparing. Nothing here can stop a sync: a failed count, series
    read or marker statement is one `Late data: error …` line and the series
    are calculated as before; a database without `gha_events`, `gha_commits`
    or `gha_computed` is not compared. Not covered: hours older than the
    window, and commits added outside a sync.
  * Go⇄Rust tests: `cmd/gha2db_sync/tests/compat.rs` — every sub-command is a
    fake script recording its arguments and `GHA2DB_*` environment; scratch
    project databases (`gha_events`/`gha_parsed`/`gha_computed`/quick ranges)
    per side plus an old row in `devstats.gha_logs` to observe `ClearDBLogs`;
    the whole default flow, cron (`PATH`/`GHA2DB_DATADIR`) vs local mode,
    every skip/force knob, dates and quick ranges, metric filtering, period
    and aggregate combinations, `FORCE_PERIODS`, `COMPUTE_ALL`, `gha_computed`
    markers, histograms in ST and MT modes with tolerated/fatal failures and
    `wait_after_fail`, env maps, `series_name_map`/`desc`/`drop`, all the
    fatal paths (missing/unknown project or yaml, bad periods/aggregates,
    failing sub-commands, invalid env keys); late data (the fake tools add
    and remove `gha_events`/`gha_commits` rows through `psql` like the real
    ones do during a sync — skipped without `psql`): detection per tool, the
    window and its limits, the marker of an earlier sync, fatal and allowed
    failures, partial, reset, forced and metrics-only runs, `start_from`/
    `last_hours`, the printed queries, failing count and marker statements,
    stale, removed and up to date points of the hourly events series, another
    last series, an unreadable series; the marker left in `gha_computed` is
    compared too. Compared: exit code, stdout
    (durations, timestamps, random hours and the scratch paths masked; sorted
    where parallel histograms make the order scheduling dependent), the
    `Error:` lines of stderr, the recorded invocations and the `gha_logs`
    clearing.
  * Deviations: Go prints local non-UTC timestamps with a zone *name*
    (`CEST`), Rust with the numeric offset (`+0200 +0200`); a failing
    histogram is reported before the deferred "Calculated histogram" line on
    both sides but Go's unbuffered result channel delays that line until the
    main thread receives it (ordering only); Go's random map order in
    `processEnvMap` when a conditional key collides with a plain one; yaml
    error wording; the dead helpers `addPeriodSuffix`, `joinedCartesian` and
    `createSeriesFromFormula` are not ported.
* `import_affs`
  * `cmd/import_affs/import_affs.go` transcribed: the JSON (`GHA2DB_AFFILIATIONS_JSON`
    or argv[1], default `github_users.json`; `GHA2DB_DATADIR` prefixed unless
    `GHA2DB_LOCAL`) is decoded with a Go/jsoniter-compatible struct decoder
    (case-insensitive keys, last duplicate wins, `null` elements, `int`
    fields, the "unexpected EOF"/"invalid character" fatals), the
    `companies.yaml` acquisitions map (`GHA2DB_COMPANY_ACQ_YAML`, missing →
    no mapping, malformed / self-mapping / duplicate destination / cyclic
    definitions are fatal, regexps compiled through `goregex`,
    `GHA2DB_SKIP_COMPANY_ACQ`), `hide.csv` (`hide/hide.csv` or
    `GHA2DB_DATADIR/hide/hide.csv`, sha1 of the lowercased login), the
    `GHA2DB_CHECK_IMPORTED_SHA`/`GHA2DB_ONLY_CHECK_IMPORTED_SHA` flow on
    `gha_imported_shas` (sha256 of the file), `GHA2DB_DRY_RUN` (exit 2 after
    the summary), then the seven phases: actors (login/name score, `null`
    names, ≤120-byte truncation, per-login email/name/country/sex/tz/age
    aggregation with the `tz` → `tz_offset` lookup through
    `pg_timezone_names`), the `gha_actors` insert/update (`Added actors:`,
    `updated actors:`, `non-changed:`), `gha_actors_emails`/`gha_actors_names`
    (`emails added up to`/`names added up to` count attempts), the two-way
    login/id correlations (`findActors`, `gone too deep:` non-fatal error at
    depth 10, `new logins`), companies (`processCompany`: shortened
    original and mapped names, `Mapped to 'X' … checked regexp: N, cache
    hit: M` / `Non-acquired companies:` statistics), affiliations
    (`processRoll`: `< date` markers, quoted names, `Unknown`/`NotFound`
    placeholders, `Affiliations added up to:`), `GHA2DB_ST` / `GHA2DB_NCPUS`
    (≤10 workers), `Time:`. `GHA2DB_AFFS_CLEAN` collects the rows of
    `gha_actors_emails`, `gha_actors_names`, `gha_companies` and
    `gha_actors_affiliations` and writes them in one transaction (sorted,
    1000 rows per insert) after `scripts/clean_affiliations.sql`, together
    with the imported SHAs; the complete transaction is repeated on SQLSTATE
    40001/40P01 and on the retry/reconnect conditions (`GHA2DB_TRIALS`),
    `Clean and import in a single transaction: …` summary line.
    What an import changed is logged: `Added actor: <login>` and
    `Updated actor: <login>: <columns that differed>` after the actors
    summary, and at the end `Changes: emails: A -> B, names: …, companies: …,
    affiliations: …`, `Changes: added companies: N, removed companies: N,
    actors with changed affiliations: N`, `Added company:` / `Removed
    company:` and `Changed affiliations: <login> (<actor id>): '<before>' ->
    '<after>'` (`company < date, …, company [sources]`, built by PostgreSQL)
    — every list sorted, at most 100 lines, then `… not listed: N`. The
    tables are read before the first write (`GHA2DB_AFFS_CLEAN`: right before
    the transaction) and after the last one. The report is best effort: its
    queries run in transactions of their own with a lock timeout (10 s) and
    a statement timeout (60 s), and neither a failed query nor a panic in it
    fails the import (`Cannot report changes: …` on stderr, exit code and
    tables as without the report).
  * Go⇄Rust tests: `cmd/import_affs/tests/compat.rs` — 46 scenarios on scratch
    databases (the six tables' DDL from `structure`), probe JSON, the real
    `util_json/test_affs.json` + `companies.yaml` (ST and MT), two-phase runs
    with a correlation SQL step in between (ST and MT), argv/env/`DATADIR`
    file resolution, missing/malformed JSON and YAML (7 JSON syntax cases),
    every acquisitions validation fatal, invalid regexps, skipped
    acquisitions, long company/affiliation names, the imported-sha flow
    (check / only-check / new file), dry run, hidden logins (with and without
    the csv header), scoring, updates of existing actors, deep correlation
    chains, markers/quotes in affiliations, JSON key/null handling,
    idempotent re-imports, deterministic tie-breaking (several names /
    equally long affiliation definitions for one login, imported twice),
    names longer than the 120-byte column / hidden names re-imported, and 10
    `GHA2DB_AFFS_CLEAN` scenarios: on an empty database the same database
    and output as the plain import (ST and MT), a previous import replaced
    exactly as by `clean_affiliations.sql` + plain import (`origin = 1` rows
    kept, also after a login got another actor id), an error or exhausted
    retries leave the previous import complete, a deadlock repeats the
    transaction, batches over 1000 rows, a missing or empty clean file is
    fatal before any write, and a concurrent session reads the complete
    previous import until the commit; 6 scenarios of the report of changes:
    a plain and a `GHA2DB_AFFS_CLEAN` import of a changed file (and of the
    same file again), lists over 100 lines (multi-threaded), hidden logins
    and updated actors, a known login with a new actor id, and a failed
    report query that leaves the import untouched.
    Compared: exit code, stdout (`Time:` masked; the per-company statistics
    and `gone too deep` lines as a multiset), the `Error:`/`PqError:` stderr
    lines and all six tables — byte for byte, including `gha_actors.name`.
  * Deviations: jsoniter error wording (`Error: '…'` line) for malformed JSON
    is not reproduced (exit code is). Bug 49 (fixed in Go, Rust already
    behaved so): with several names for one login, or several equally long
    affiliation definitions of the same source priority, Go stored a random
    map key — in the real `github_users.json` that is 215 logins whose name
    and 397 logins whose company (393 of them *different* companies, e.g.
    CloudBees vs Red Hat) changed on every daily import; both sides now take
    the smallest (byte order) candidate, and acquisition regexps are applied
    in `companies.yaml` order (first match wins). Bug 51 (both sides): the
    re-import compared the raw name with the stored one (truncated to 120
    bytes, hidden if configured), so such actors were "updated" to the same
    value on every run.

* `calc_metric`
  * `cmd/calc_metric/calc_metric.go` transcribed: `series_name_or_func sql_file
    from to period [options]` (fewer arguments → banner + usage on stdout, exit
    1), the comma-separated options (`hist`, `desc:time_diff_as_string`,
    `multivalue`, `escape_value_name`, `skip_escape_series_name`,
    `annotations_ranges`, `skip_past`, `merge_series:name`, `custom_data`,
    `custom_data_unique_time` (alone → fatal), `drop:t1;t2` (needs
    `GHA2DB_ENABLE_METRICS_DROP`, forbidden with `hist`, `Truncating table`
    unless `GHA2DB_DEBUG=-1`, `warning: failed dropping table` on dependent
    objects), `project_scale:f` (invalid/negative → `1.0`, printed with `%f`),
    `series_name_map` (`map[k:v …]` exact lookup); every interval of
    `GetIntervalFunctions` (`hN` steps hourly with an N-hour window, `dN`,
    `w`, `m`, `q`, `y`; unknown → exit 1), `to` inclusive, from > to → nothing
    computed (Go bug 36); the query placeholders (`{{from}}`/`{{to}}`, `{{n}}`,
    `{{period}}`, `{{range}}`, `{{exclude_bots}}` from `util_sql/exclude_bots.sql`
    under `./` (`GHA2DB_LOCAL`) or `GHA2DB_DATADIR`, `{{project_scale}}`,
    `{{rnd}}`); the naming functions (`multi_row_single_column` /
    `multi_row_multi_column` / `single_row_multi_column` with the `prefix,`,
    `prefix;repo;a,b`, backtick and `series_name_map` forms, escaped or
    verbatim names, `Info:` lines for unusable row names); single values
    (`NULL` → 0, several single-number rows → non-fatal `Error:` lines and the
    last row); descriptions (`descr` column), multivalue columns (`name_t/_v/_s`
    with `custom_data`), custom data (`dt`/`str` columns, `series` when merged,
    `custom_data_unique_time` de-duplication); histograms (`Histogram running
    interval …`, `{{period}}` = `N interval` (`3N month` for quarters), fake
    times counting down hourly from 2012-07-01, the period's rows deleted
    first, `annotations_ranges` from `tquick_ranges` (`Found quick range:`,
    `quick range not found` fatal, `skip_past` + `gha_computed` bookkeeping
    with the last two path components as key, `Skipping past quick range: …
    (already computed)`), `range:YYYY-MM-DD,YYYY-MM-DD` (normalised to full
    timestamps, one date → fatal), typed multivalue specs `name:f|s`, merged
    histogram series); `hll` values (`hll_empty()` for `NULL`, text round
    trip); `GHA2DB_SKIPTSDB` (no tables, no bookkeeping); `GHA2DB_NCPUS`
    workers (`Running (on N CPUs)`, sorted interleaving); `gha_last_computed`
    written by the deferred `setLastComputed` also on fatal errors (Go
    `defer` emulated through `error::defer`, which also captures the `range:`
    abbreviation normalised later); the `Ignored grant select on` lines;
    `GHA2DB_DEBUG` output (`NewTSPoint:`/`AddTSPoint:`/`#N` points, `structural
    sqls:` DDL, `upserts: N`).
  * Go⇄Rust tests: `cmd/calc_metric/tests/compat.rs` — 98 scenarios on scratch
    databases (a 60-event fixture with bots and three repositories,
    `tquick_ranges`, 44 metric SQL shapes in `compat/fixtures/calc_metric/`):
    usage, every interval, MT, project scale, multi-row/-column naming,
    `series_name_map`, multivalue (escaped / verbatim / merged / custom),
    custom data (merged, unique time, multi-column, `NULL` time fatal), temp
    tables in metric SQL, bad SQL (ST and MT), missing SQL / exclude-bots
    files, `GHA2DB_DATADIR` mode, `GHA2DB_SKIPTSDB`, `GHA2DB_DEBUG`, the drop
    option (enabled / disabled / quiet / SKIPTSDB / dependent view / with
    `hist`), histograms (d/q/d7 with `{{n}}`, rerun replaces the period's
    rows, annotation ranges, `skip_past` reruns, open-ended range, unknown
    range, explicit `range:` (valid / malformed), multi-row single/multi
    column, merged, custom data, multivalue with typed specs, the `NULL` /
    bad-type / two-names / `NULL` name fatals, project scale, SKIPTSDB, DEBUG)
    and `hll` (single, `NULL`, multi-row, multi-column, multivalue, custom,
    MT; skipped when the extension is missing). Compared: exit code, stdout
    (`Time:`, timestamps and the `added` time of debug points masked; the
    `Ignored grant`/DDL lines and MT output as a multiset), the
    `Error:`/`PqError:` stderr lines, every created series table (columns,
    indexes, rows) and the `gha_last_computed`/`gha_computed` bookkeeping.
  * Deviations: Go's random map order for multivalue columns, the `Ignored
    grant select on` / debug DDL lines and `Quick ranges: %+v` (Rust: sorted);
    Go's `strconv`/`sql: Scan error` wording of the multivalue `NULL` fatals;
    the interleaving of MT output; the dead `mergeESSeriesName` helper is not
    ported.
* `annotations`
  * `cmd/annotations/annotations.go` + the library's `annotations.go`
    transcribed (`devstatscode::annotations`): `GHA2DB_PROJECT` required,
    `projects.yaml` (`GHA2DB_PROJECTS_YAML`) from `./` (`GHA2DB_LOCAL`) or
    `GHA2DB_DATADIR`, unknown project → fatal `project 'x' not found in
    'projects.yaml'`; with a `main_repo` the tags of
    `<GHA2DB_REPOS_DIR><org/repo>` are listed through `git_tags.sh`
    (`./git/git_tags.sh` with `GHA2DB_LOCAL_CMD`, else from the PATH; env
    `GIT_TERMINAL_PROMPT=0`; `org/repo` format checked first), filtered by
    `annotation_regexp` (invalid → exit 2), tags with an empty time skipped
    (debug line), a non-numeric time reported (`Invalid time returned for
    repo: …`, always) and skipped, tags before 2012-07-01 skipped (debug
    line), the message cut at 40 **bytes** with `\n`/`\r`/`\t` → space,
    sorted by date and de-duplicated per hour (`Skipping annotation {…}
    because its hour date is the same as the previous one`; the dedupe starts
    at 2012-07-01 00:00, so a tag in that very hour is dropped too — as in
    Go); without a `main_repo` the fake `Project start` / `First CNCF project
    join date` annotations (only for sane dates ≥ 2012-07-01, join > start)
    or the single `Project start` one. `ProcessAnnotations`: the
    `annotations` points (fields `title`/`description`), the milestone
    annotations (`Project start date`, `CNCF join date` — both only when join
    > start; `Moved to incubating state`, `Graduated`, `Archived`), the
    `quick_ranges` tag points (12 fixed periods from 2012-07-01 00:00 hourly,
    `a_i_j` / `a_i_n` between consecutive annotations and to
    `NextDayStart(now)`, `c_b`/`c_n` and — in the right order and after the
    join date — `c_j_i`, `c_i_g`/`c_i_n`, `c_j_g`, `c_g_n`), the stale
    `like '%_n'` rows deleted first (when the table and column exist),
    `WriteTSPoints`, and the `annotations` points copied as
    `annotations_shared` (period = project, field `repo` = main repo) into
    `shared_db` unless `GHA2DB_SKIP_SHAREDDB`; `GHA2DB_SKIPTSDB` writes
    nothing (`Skipping annotations series write` debug line). Time handling
    is Go's: tag times are local (`time.Unix`) and `HourStart` relabels the
    wall clock as UTC, so the stored times and range strings depend on `TZ`
    exactly like the Go binary's (`time::wall_as_utc`). Go strings are byte
    strings, so the script output is processed as bytes
    (`exec::exec_command_bytes`): the 40-byte cut may split a multi-byte
    character, which — like Go's `SafeUTF8String` — is dropped when written,
    NUL bytes are removed, invalid UTF-8 disappears.
  * Go⇄Rust tests: `cmd/annotations/tests/compat.rs` — 73 scenarios, each
    on scratch databases (plus a scratch shared database where needed) and a
    scratch directory with `projects.yaml`, `git/git_tags.sh` (the real
    script from `compat/fixtures/annotations/`, a stand-in `sh` script, or
    none) and a real git repository built with fixed dates
    (`GIT_CONFIG_GLOBAL=/dev/null`, lightweight + annotated tags): the full
    project (all dates, regexp, debug), every milestone-date combination
    (start/join only, join ≤ start, incubating/graduated in the wrong order or
    before the join date, archived, incubating without join, dates with
    offsets), the fake-annotation paths, `shared_db` (written, skipped, no
    main repo, rerun), `GHA2DB_SKIPTSDB`, reruns (idempotent, stale `%_n`
    rows — `_` being a LIKE wildcard —, pre-existing tables with a missing or
    an extra column, edited rows restored), tag edge cases (first hour of
    2012-07-01, several tags per hour, 40-byte cuts of 2-/3-/4-byte
    characters, unicode names, no tags, 30 tags), broken `git_tags.sh`
    output (empty / non-numeric / negative / epoch / year-2100 / `+`-signed
    times, 1/2/4 fields fatal, trimming incl. NBSP and CRLF, control
    characters and NULs, invalid UTF-8 in messages and names, duplicate
    names, unsorted output, exit ≠ 0 after output, stderr on success, the
    script's argument and environment), the error paths (invalid regexp, bad
    `main_repo`, missing repository / script (`./git/` and PATH) / yaml /
    `GHA2DB_PROJECT`, unknown project, invalid or empty yaml), PATH mode,
    `GHA2DB_DATADIR` mode, a custom yaml name and `TZ=Europe/Warsaw`,
    `America/New_York`, `Asia/Kolkata` (shifted hours, half-hour zone, tags
    moving into one local hour). Compared: exit code, stdout (durations, the
    `added` stamp of debug points and zone names masked; the DDL/`grant` lines
    as a multiset with the `create table` columns sorted), the `Error:`
    stderr lines and afterwards `sannotations`, `tquick_ranges` (columns,
    indexes, rows) and the shared `sannotations_shared`.
  * Deviations: `%v` of a non-UTC local time prints `+0200 +0200` instead of
    Go's `+0200 CEST` (the `Skipping annotation {…}` debug line only); an
    invalid `annotation_regexp` is a fatal `Error:` (exit 2) instead of Go's
    `MustCompile` panic (exit 2 too), with the regex crate's wording; the
    debug `Series: annotations:` line shows the message after the invalid
    bytes were dropped (Go prints the raw bytes); tags with identical
    timestamps are sorted stably (Go's `sort.Sort` is not stable).
* `get_repos`
  * `cmd/get_repos/get_repos.go` → `src/main.rs` and
    `cmd/get_repos/fetch_commits.go` → `src/fetch_commits.rs` transcribed.
    `GHA2DB_GETREPOSSKIP` makes the tool print only the final timing line.
    Otherwise `projects.yaml` (`GHA2DB_LOCAL` / `GHA2DB_DATADIR` /
    `GHA2DB_PROJECTS_YAML`) gives the enabled projects (`GHA2DB_PROJECTS_COMMITS`
    filter, `disabled`, `files_skip_pattern`, `main_repo`), their databases
    and the `gha_repos` of every database (`org/repo` names only, orgs
    grouped, all-project `dbs`/`repos`/`repoDBs` maps) and the four phases run
    in order: **repos** (`GHA2DB_PROCESS_REPOS`: `git/git_reset_pull.sh` on
    an existing clone or `git clone` into `GHA2DB_REPOS_DIR/org/repo`,
    per-org goroutines/threads, `GHA2DB_EXTERNAL_INFO` prints the
    `all_repos.sh`/`all_orgs.sh` style listings, `Pulled …`/`Cloned …`
    debug and the `Successfully processed N/M repos` summary), **backfill**
    (`GHA2DB_FETCH_COMMITS_MODE` 1 = PushEvents without `gha_commits`
    rows, 2 = also truncated payloads; per-DB `selectPushEventsNeedingCommits`
    since the last processed event (or `GHA2DB_STARTDT`),
    `git/git_commits_range.sh` before..head per event (a `128` exit is
    retried once with `git fetch`, empty ranges are warned about, ancestry is
    not enforced), `git/git_commits.sh` metadata in `GHA2DB_GIT_COMMITS_BATCH`
    batches with bisection on failure (base64 fields, `♂♀` separators),
    actor lookup chain login → `gha_actors.name` → `gha_actors_names` →
    `gha_actors_emails` (highest id) with `hide.csv` anonymisation
    (`anon-<sha1>`), `author_id`/`committer_id` 0 when unknown, trailer roles
    into `gha_commits_roles`, `Warning: … payload size=N, computed commits=M`),
    **orphan restore** (`GHA2DB_RESTORE_ORPHAN_COMMITS`: commits that
    *landed* on `refs/remotes/origin/HEAD` → `origin/main` → `HEAD` and on
    every other `refs/remotes/origin/*` branch whose tip moved within
    `GHA2DB_ORPHAN_COMMITS_RANGE` (a PostgreSQL interval, default `8 hours`;
    `GHA2DB_ORPHAN_COMMITS_DEFAULT_BRANCH_ONLY` limits the scan to the
    default branch) and have no `gha_commits` row — the window is the
    branch's first-parent history since `git rev-list -1 --first-parent
    --before=<since>` (`<boundary>..<ref>`, so merged commits with old
    author/committer dates are found too), grouped by the first-parent
    step that brought them in into GHA-shaped artificial negative
    `PushEvent`s (`negative_artificial_id(PushEvent, repo, head)`, payload
    `ref=refs/heads/<branch>`, `head`, `befor` = first parent, `size` =
    commits landed, `created_at` = the step's committer date, actor = the
    step's committer or, for GitHub's web-flow `noreply@github.com`
    committer, its author); an existing PushEvent of the same repo and head
    is reused (its commits join it), other events with the same id are
    conflicts and skipped, commits are handled once per clone across
    branches, `gha_skip_commits` honoured, then the targeted
    `RunEventIDsPostprocessDB` (or `targeted postprocess skipped: gha_texts
    is empty…`); `GHA2DB_ORPHAN_COMMITS_NO_GROUPING` restores the legacy
    shape — one event per commit whose *commit date* is within the range
    (`git log --since=YYYY-MM-DD`), ref = the remote ref, no `befor`,
    author and author date) and **commits** (`GHA2DB_PROCESS_COMMITS`:
    `util_sql/list_unprocessed_commits_files.sql` → `git/git_files.sh`
    per commit into `gha_commits_files` (`files_skip_pattern`, `Invalid time`
    breaks, a line without `♂♀` is fatal, no files → `gha_skip_commits`
    reason 1), `util_sql/create_events_commits.sql`, then
    `list_unprocessed_commits_loc.sql` → `git/git_loc.sh` shortstat parsing
    (`N file(s) changed`, `insertion(s)(+)`, `deletion(s)(-)`, garbage →
    zeros) into `gha_commits` (no row → reason 2), `GHA2DB_SKIP_COMMITS_FILES`
    / `GHA2DB_SKIP_COMMITS_LOC`, `Got N (P%) new commit's files/BOC stats, …`
    summaries). `GHA2DB_ST`/`GHA2DB_NCPUS` select the thread count for every
    phase, `GHA2DB_DEBUG` 1/2 the verbosity.
  * Excluded repositories (2026-11-20, Go and Rust alike): `get_repos`
    honours the project's `GHA2DB_EXCLUDE_REPOS` like `gha2db` and `ghapi2db`
    do. A repository named in the list is on none of the project's lists: no
    clone/pull, no PushEvent commit backfill, no orphan commit restore
    (`<db>: skipped N excluded repo(s) (GHA2DB_EXCLUDE_REPOS)` per database,
    in debug mode also `<db>: <repo> is excluded (GHA2DB_EXCLUDE_REPOS),
    skipping` per repository). The orphan restore also skips a historical
    clone whose current name is excluded, because its commits would be
    attributed to the excluded name (`Restoring orphan commits: DB '<db>':
    skipped N historical alias clone(s) of excluded repo(s)
    (GHA2DB_EXCLUDE_REPOS)`). The list is resolved per project
    (`ProjectExcludeRepos` / `project_exclude_repos`) the way the project's own
    gha2db_sync does it: the `env` of the project in `projects.yaml` when it
    defines the variable (unless `ENV_SET`), else the environment. So it also
    works in the runs that carry no project environment (the fetch-only step
    of `devstats`, `repos.sh`, runs for many projects), and a repository that
    one project excludes is still processed for another project that tracks
    it. Stored data is not touched: events, commits and clones of an excluded
    repository stay as they are. Before, Knative kept getting about 11
    artificial `PushEvent`s a day for `tektoncd/pipeline`, which left the
    project in 2019. Tests: Go `TestProjectExcludeRepos`, Rust
    `project_exclude_repos_cases`, 11 `exclude_repos_*` compat cases (3 of
    them controls without a list).
  * Excluded owners (2026-11-23, Go and Rust alike): `GHA2DB_EXCLUDE_ORGS` is
    a comma separated list of repository owners (organizations or users);
    every repository of a listed owner is excluded exactly like a repository
    named in `GHA2DB_EXCLUDE_REPOS`, in the same tools (`gha2db`, `ghapi2db`,
    `get_repos`, `reconcile_dbs`). The owner is the part of the full name
    before the first `/`, compared exactly like the names (no trimming, case
    sensitive); a pre-2015 name without an owner is never excluded by an
    owner. The names list is checked first (`RepoExcludedBy` /
    `repo_excluded_by` tells which setting excludes a name). It is meant for
    the organizations a project moves its retired repositories to
    (`<org>-archive`, `<org>-retired`) and for organizations outside the
    project that took repositories over: one owner instead of a growing list
    of names. Messages: `<db>: skipped N repo(s) of excluded org(s)
    (GHA2DB_EXCLUDE_ORGS)` (debug: `<db>: <repo> is excluded
    (GHA2DB_EXCLUDE_ORGS), skipping`), `Restoring orphan commits: DB '<db>':
    skipped N historical alias clone(s) of repo(s) of excluded org(s)
    (GHA2DB_EXCLUDE_ORGS)`, and the filter line of `reconcile_dbs` and
    `ghapi2db` gets `, N excluded org(s)` after the excluded repositories
    count (only when the list is not empty, so nothing changes without the
    setting). Resolved per project like the names list
    (`ProjectExcludeOrgs` / `project_exclude_orgs`). Stored data is not
    touched. Tests: Go `TestRepoExcludedBy`, `TestProjectFilterExcludeOrgs`,
    `TestProjectExcludeOrgs` and 12 more `TestRepoHit` cases, the Rust twins,
    and compat cases: 4 `exclude_orgs_*` in `gha2db`, 12 in `get_repos`, 3 in
    `ghapi2db`, 2 in `reconcile_dbs`.
  * Go⇄Rust tests: `cmd/get_repos/tests/compat.rs` — 155 scenarios, each on
    scratch databases (`full_structure.sql`, seeded `gha_repos`, actors with
    emails/names and two PushEvents with payloads) and a scratch directory
    with `projects.yaml`, the real `git/*.sh` + `util_sql/*.sql` fixtures
    from `compat/fixtures/get_repos/` (or wrapped / fake / missing scripts)
    and a real git repository (an upstream with 5 dated commits by two
    authors, trailers and a unicode message, a bare origin at commit 4 and a
    working clone reset to a chosen commit): the repos phase (clone, pull,
    reset failure, no repos dir, repo path is a file, a second org, external
    info, script missing/failing, `GETREPOSSKIP`), backfill mode 1 and 2
    (fresh, rerun, a new event after the rerun, `STARTDT`, hidden emails and
    names, every step of the actor lookup chain, weird payloads — empty,
    equal before/head, unknown head, non fast-forward —, the 128 retry, range
    failures, batch sizes 1/2 with bisection, all-failing / partial /
    corrupt-base64 metadata, one clone shared by two DBs, MT), orphan restore
    (wide/default/invalid ranges, quiet, after a backfill, seeded `gha_texts`,
    rerun, `origin/HEAD` fallback, `gha_skip_commits`, event conflicts, same
    id same event, hide, actor resolution, metadata failures, batches, two
    repos sharing commits, renamed repos (historical alias clones), the push
    shape — landing window with 2020-dated commits merged today, legacy
    `NO_GROUPING` shape and its reuse by a grouped run, web-flow committer,
    all `origin/*` branches / `DEFAULT_BRANCH_ONLY`, stale branches, shared
    history between branches —, MT, two DBs) and the commits phase (fresh, after a
    backfill, files/LOC/both skipped, nothing to do, rerun, debug 2, every
    `git_files.sh` / `git_loc.sh` failure mode incl. empty/invalid times,
    invalid lines, special sizes, garbage and singular/plural shortstats, not
    cloned repo, missing sql, MT, two DBs) plus full-flow runs (ST, MT, two
    DBs × two repos, `GHA2DB_DATADIR` mode). Compared: exit code, stdout
    (durations, `since <ts>` and `[N:<now>` SQL argument dumps masked;
    as a multiset for multi-repo/DB runs), the `Error:` stderr lines, the
    clone's HEAD and afterwards `gha_commits`, `gha_commits_roles`,
    `gha_commits_files`, `gha_events_commits_files`, `gha_skip_commits` (modulo
    `dt = now()`), and the artificial `gha_events`/`gha_payloads` rows.
  * Deviations: Go iterates its `dbs`/`repos`/`repoDBs` maps in random order,
    Rust uses sorted maps — the per-DB/per-repo output order (and which of two
    repositories sharing the same commits restores them as orphans) is
    deterministic in Rust; multi-threaded output interleaving differs; the
    `%q` quoting of actor names/emails is exact for ASCII control characters
    only; prepared statements became per-call executions (same SQL); the
    Rust stderr has no Go stack trace after an `Error:` line.

* `sync_issues`
  * `cmd/sync_issues/sync_issues.go` → `src/main.rs` transcribed on top of the
    new `devstatscode::{github, ghapi}` modules. Same behaviour: the
    `GHA2DB_ISSUES_SYNC_SQL` query (with `FROM1`/`TO1`, `FROM2`/`TO2`, …
    replacements up to the first missing `FROMn`) yields `(repo, number)`
    rows, duplicates are dropped (`Duplicated issue: …` in debug mode),
    invalid repo names are skipped, every issue is fetched with `Issues.Get`
    (and PRs additionally with `PullRequests.Get`) through the
    `GetRateLimits` / `MinGHAPIPoints` / `MaxGHAPIWaitSeconds` /
    `MaxGHAPIRetry` retry loop with `HandlePossibleError` (`404`/`409` →
    `Warning: not found`, `410` → `Warning: issue is deleted`, `301` →
    `Warning: This issue has been transferred`, `502` → retried, rate limit →
    retried, abuse → `2^(try+3)` s sleep, anything else → `<argv0> error:
    <Go type>:<message>, non fatal, exiting 0 status`), a transferred issue
    (number mismatch) is reported, and the final `SyncIssuesState(manual =
    true)` adds artificial `sync` events (`gha_events`/`gha_payloads`/
    `gha_issues`(+labels, assignees)/`gha_milestones`/`gha_actors`,
    `gha_pull_requests`(+assignees, requested reviewers)) only when the latest
    stored state differs, printing the `Issues to process:`/`Issues:`/`PRs:`
    info blocks and the `Manually processed …` summaries. Knobs:
    `GHA2DB_GITHUB_OAUTH` (token list, `-` or a file), `GHA2DB_MIN_GHAPI_POINTS`,
    `GHA2DB_MAX_GHAPI_WAIT`, `GHA2DB_MAX_GHAPI_RETRY`, `GHA2DB_GHAPI_RATE_LIMITS_CACHE`
    (see `ghapi2db` below), `GHA2DB_GITHUB_DEBUG`, `GHA2DB_SKIPPDB`,
    `GHA2DB_ST`/`GHA2DB_NCPUS`, `GHA2DB_DEBUG`, `hide/hide.csv`.
  * `GHA2DB_GITHUB_API_URL` (new, in Go and Rust): overrides the API base URL
    (`https://api.github.com/` by default) — GitHub Enterprise or a test
    server; unset → unchanged behaviour.
  * Go⇄Rust tests: `cmd/sync_issues/tests/compat.rs` — 53 scenarios, each side
    on a scratch database (`full_structure.sql` + a seeded repo event and
    actors) against its own scripted fake GitHub API server
    (`compat/src/github.rs`: routed responses in sequence, per-token rate
    limit state, `/rate_limit`, request log): input handling (no/bad/empty
    SQL, `FROMn`/`TOn`, duplicates, invalid repos), new / unchanged / changed
    issues (state, title, lock, closed_at, milestone, assignee, labels,
    assignees, removals, several stored events, rerun, NULL body, unicode,
    65535-byte truncation), PRs (new, unchanged, merged with milestone /
    assignees / reviewers), every `HandlePossibleError` branch (404, 410,
    409, 502 retried, retry limit, 301 without and with `Location`,
    transferred number, 500, 202, malformed JSON), a dead API (abort / wait
    then give up), `/rate_limit` 403 / `{}` / 500, `Issues.Get` rate limited
    once / always, abuse with `GHA2DB_GITHUB_DEBUG`, `GHA2DB_MIN_GHAPI_POINTS`
    wait / abort, two tokens (hint by points, tie by reset), token file, `-`,
    unset, `GHA2DB_SKIPPDB`, `GHA2DB_DEBUG=2`, `hide.csv`, two repos (repo id
    `-1`), MT. Compared: exit code, stdout (durations, now-derived event ids /
    timestamps, the API URL and binary path masked; multiset for MT), the
    `Error:` stderr lines, the full database contents and the sequence of API
    requests (method, path, `Accept`, token).
  * Deviations: `User-Agent: devstatscode-rust` (Go: `go-github/38.1.0`);
    JSON decoder messages differ (the Go type `*json.SyntaxError` /
    `*json.UnmarshalTypeError` and the exit path are the same); Go's
    `%T` type names are reproduced for the go-github / `url.Error` / JSON
    errors only; malformed API payloads (e.g. a label without `id`) end in a
    Go nil-pointer panic vs a Rust `expect` panic (both exit 2); Go map
    iteration order in `SyncIssuesState` loops vs sorted maps (output blocks
    are sorted on both sides anyway); MT output interleaving and the
    artificial event id collisions (`UnixNano / 31622`) are timing dependent
    on both sides.

* `ghapi2db`
  * `cmd/ghapi2db/ghapi2db.go` + `restore.go` → `src/main.rs` + `src/restore.rs`
    on top of `devstatscode::{github, ghapi, restore}`. Same passes in the same
    order, each skippable with its `GHA2DB_GHAPISKIP*` flag (`GHA2DB_GHAPISKIP`
    skips everything but the final `Time:` line): **licenses**
    (`Repositories.License` for recent repos without one,
    `GHA2DB_FORCE_API_LICENSES` rechecks all, `gha_repos.license_*` update),
    **languages** (`ListLanguages` → `gha_repos_langs` rows incl. zero-byte
    languages, the `unknown,0,0.0` marker when nothing is returned,
    `GHA2DB_FORCE_API_LANGS`), **events** (`Issues.ListRepositoryEvents` paged
    until an event older than `recentDt`, issue/PR state per event,
    `GHA2DB_ONLY_EVENTS`/`ONLY_ISSUES`/`ONLY_MILESTONE`/`GHA2DB_GHAPISKIPISSUES`/
    `GHAPISKIPPRS`, `SyncIssuesState` with artificial `281474976710656 + <REST
    event id>` events, PR fetched once per issue, `GHA2DB_GITHUB_DEBUG` rate /
    EventID output), **commits** (`Repositories.ListCommits` in the autofetch
    range `[max(dup_created_at with author email) − 2 min, max(dup_created_at) +
    2 min]` or `DTFROM`/`DTTO`, `gha_commits` author/committer enrichment with
    the `difference for sha …` reports, `gha_actors`/`gha_actors_emails`/
    `gha_actors_names` writes — to the shared `GHA2DB_AFFILIATIONS_DB` when
    configured — and the API-calls summary), then the five **restore** passes
    (`ghapi2db comments|reviews|forks|releases|stars restore: processing N repos,
    recent date: …` / `processed N repos, P pages, checked C, restored R`):
    issue, review and commit comments (the latter walked from the last page
    backwards while a page still holds a recent comment), reviews of PRs
    updated since `recentDt`, forks, releases with assets, and stargazers over
    GraphQL (`GHA2DB_GITHUB_OAUTH` tokens tried in turn; `stars restore needs
    GHA2DB_GITHUB_OAUTH token(s), skipping` without one). Restored objects reuse
    the raw GH Archive event when exactly one matches (verified through the
    payload's `comment_id`/`forkee_id`/`release_id`) and get the artificial
    `ArtificialIDBase + kind offset + object id` (stars: `NegativeArtificialID`)
    event otherwise; comment/review restores end with the targeted
    `util_sql/postprocess_{texts,labels,issues_prs}_ids.sql` run (`targeted
    postprocess executed for N restored event id(s)` or `… skipped: gha_texts is
    empty, full structure rebuild pending`). Every API call goes through the
    `GetRateLimits`/`MinGHAPIPoints`/`MaxGHAPIWaitSeconds`/`MaxGHAPIRetry`/
    `GHA2DB_GHAPI_ERROR_FATAL` handling with Go's messages (`API limit reached,
    waiting …`, `abuse detected, waiting …, retry i/n`, `rate limited, reset in
    …, skipping`, `status 500, skipping`, `giving up after N retries`, `error:
    …, skipping`). Knobs: `GHA2DB_RECENT_RANGE`, `GHA2DB_RECENT_REPOS_RANGE`,
    `GHA2DB_MIN_GHAPI_POINTS`, `GHA2DB_MAX_GHAPI_WAIT`, `GHA2DB_MAX_GHAPI_RETRY`,
    `GHA2DB_GHAPI_RATE_LIMITS_CACHE`, `GHA2DB_NO_AUTOFETCHCOMMITS`,
    `GHA2DB_SKIPPDB`, `GHA2DB_ST`/`GHA2DB_NCPUS`, `GHA2DB_DEBUG`,
    `GHA2DB_GITHUB_DEBUG`, `GHA2DB_GITHUB_OAUTH`, `GHA2DB_GITHUB_API_URL`,
    `GHA2DB_AFFILIATIONS_DB`, `GHA2DB_LOCAL`, `hide/hide.csv`.
  * Repository scope (2026-09-14, Go and Rust alike — see
    `docs/ghapi2db-gha-gaps.md` P1-A): by default every `gha_repos` repository
    is in scope (lib `GetTrackedRepos`/`get_tracked_repos`: one current name per
    id = the name of its newest native event, other names are "historical" and
    skipped; `ghapi2db scope: N repos from gha_repos (I ids), H historical names
    skipped`), and one GraphQL **heartbeat** per process (`heartbeat.go` /
    `heartbeat.rs`, 50 repos per query, `ghapi2db heartbeat: N repos in Q
    GraphQL queries: F found, N not found, M moved, U unknown, A archived; active
    since …: pushes P, issues I, PRs R, forks F, releases L, stars S`) decides
    which repos each pass may skip (`… processing N repos (heartbeat: K
    skipped) …`, per-repo `skipped by heartbeat (no <gate> since …)` with
    `GHA2DB_DEBUG`): events need issue/PR updates, commits pushes, comments
    either, reviews PR updates, forks/releases a newer fork/release, stars a
    `stargazerCount` differing from the newest `gha_forkees` snapshot at or
    before the recent date. Repos GitHub cannot resolve (or whose name now
    belongs to another repository id — `WARNING: … resolves to … but is tracked
    as id …`) are skipped, a heartbeat failure or a missing token processes
    everything (fail open). `GHA2DB_GHAPI_RECENT_REPOS_ONLY` restores the
    legacy "repos with events in `GHA2DB_RECENT_REPOS_RANGE`" scope without a
    heartbeat; `REPO=` and `DTFROM`/`DTTO` bypass the heartbeat. Restore passes
    resolve `repo_id`/`org_id` from `gha_repos` when a repository has no
    `gha_events` rows yet (bug 63).
  * Renamed repositories (2026-11-20, Go and Rust alike): GitHub's API always
    answers with the *current* name of a repository, also for objects older
    than a rename or a transfer. The heartbeat sees a rename (same id, another
    `nameWithOwner`; `followRenames` / `follow_renames`): the `gha_repos` row
    of the current name (and the `gha_orgs` row when the owner is an
    organization — the fragment asks `owner { __typename … }`) is added the
    way the event writer adds it and the current name replaces the database
    name in the scope, so every pass calls GitHub and stores under it. The
    database name is kept only when the new name is known under another
    repository id (the passes resolve the id from the name) or nothing may be
    written (`GHA2DB_SKIPPDB`); the commits pass keeps reading the
    `gha_commits` rows of the database name.
    **Name by time** (lib `RepoNameAt` / `repo_name_at`, best effort): each
    stored event gets the name the repository had at the event's time = the
    name of the first *native* GH Archive event (`0 < id < 2^48`) of the
    repository id at or after that time, with that name's organization id;
    when there is none (newer than everything archived, a single name, no
    native events) or the lookup fails: the name GitHub returned. Answers are
    cached per repository id; a repository with one name costs one tiny query
    per process. Applied to the feed events (also to the project-rules check:
    an event of the feed's own repository passes under a name taken from the
    archived events), the synthetic issue/PR events, the issue events
    (`IssueConfig.Repo`, only while the old name still resolves to the same
    id) and every restored comment, review, fork, release and star. Nothing
    is restored twice because of a name: objects are found by their ids, the
    stars check looks under the repository id as well, and the issue / PR id
    lookups of restored comments and reviews accept any name of the
    repository.
    **Project rules**: a repository whose current name is in the project's
    `GHA2DB_EXCLUDE_REPOS`, or whose current owner is in its
    `GHA2DB_EXCLUDE_ORGS`, is skipped by every heartbeat-gated pass (also in
    date range mode). A current name outside the project's rules while a
    former name of the same repository id is inside today's rules
    (`command_line`) prints, once per process = once per sync,
    `WARNING: repo OLD was renamed to NEW (id N) which is not tracked by
    project 'P': data is stored under the new name, update the project
    configuration` — on every sync until the configuration covers or excludes
    NEW — and its feed is still written. A repository without any name
    tracked today stays silent with its feed skipped (bug 75). Since
    2026-11-23 a former name that is only inside `hist_command_line` does not
    count: the project does not follow that repository any more (an archived
    project in a union database, an organization the project left), so its
    rename is nothing to act on — before, All CNCF and All CDF warned about
    148 such repositories on every sync. Without a heartbeat
    (`REPO=`, the legacy scope, no token, a failed heartbeat) renames are not
    seen; the name by time still applies with the names the database knows.
  * Repository counters (2026-09-14, Go and Rust alike — gaps report P1-D): a
    last pass `ghapi2db repo stats` (`GHA2DB_GHAPISKIPREPOSTATS` disables it)
    writes one `gha_forkees` snapshot per tracked repository per run —
    `stargazers_count`/`watchers` (= stars, the GH Archive semantics), `forks`,
    `open_issues` (issues + PRs, the REST semantics), `name`/`full_name`/
    `owner_id` — taken from the heartbeat (the fragment also asks
    `owner { … databaseId }`), so it costs no REST request in the default
    scope; repos without a heartbeat (`REPO=`, the legacy scope, *unknown*)
    cost one `GET /repos/{o}/{r}` each and the returned id must be the tracked
    one (`WARNING: … resolves to … (id N) which is not tracked, skipping`).
    The row hangs off the newest `gha_events` row of the repository (under
    the tracked name, else under any name — renamed repos), copies its
    `dup_actor_id`/`dup_created_at`, keeps the tracked `dup_repo_name`, sets
    `updated_at = now`, and is upserted on `(id, event_id)`: `ghapi2db repo
    stats: processed N repos, snapshots: I inserted, R refreshed; skipped: W
    without events, U unavailable; GH API calls: C` (per repo with
    `GHA2DB_DEBUG`: `… N stars, F forks, O open issues from the heartbeat|API,
    snapshot inserted|refreshed (event E)`). The counter-less rows GH Archive
    attaches to PR events since 2024-09 are upgraded in place, and the stars
    heartbeat gate now picks the newest snapshot by `updated_at`, so those
    rows cannot hide a real one.
  * Repository events feed (2026-09-14, Go and Rust alike — gaps report P1-B):
    a pass `ghapi2db repo events` (`GHA2DB_GHAPISKIPREPOEVENTS` disables it)
    running right after the licenses/languages passes and before every other
    API pass. For each repository with *any* heartbeat activity since the
    recent date (issue/PR update, push, fork, release, or a star count the
    snapshot does not know; unknown → processed, not found/moved → skipped)
    it reads `GET /repos/{o}/{r}/events?per_page=100&page=1..3` — the very
    objects GH Archive is built from; a page GitHub answers with 502 or 504
    is read 10, then 1 event per page instead, see "Feed pages GitHub cannot
    build" below — decodes each element with the gha2db
    `Event` type and writes it with the shared gha2db writer (`lib.WriteToDB`
    / `devstatscode::ghawriter::write_to_db`) under its **native id (banded
    after the event-id band epoch, see the gha2db notes), actor and time
    stamp**, hide.csv anonymisation and the gha2db actor filters
    (`GHA2DB_ACTORS_FILTER`/`ALLOW`/`FORBID`) included, all event types
    (`PushEvent` stubs without commits and 5-field PR stubs too). Ids GH Archive already
    delivered are skipped, a different event under a known id logs the
    writer's `event id collision` line. The pass applies the project's own
    org/repo/actor ingestion rules (bug 75, 2026-09-17, Go and Rust alike):
    the shared `ProjectFilter` is built once from `projects.yaml` (the
    enabled project whose `psql_db` is `PG_DB`, `GHA2DB_PROJECT` first; its
    `env` applied unless `ENV_SET`, the daily `command_line` rules — never
    the historical ones), printed as `ghapi2db repo events: filter: …` when
    active (or with `GHA2DB_DEBUG`); a repository outside the rules is not
    asked for its feed at all (debug `… <org/repo>: outside project 'p'
    org/repo rules, skipping the feed`), an event of the feed whose
    `repo.name`/actor fail them — a former name of the repository, a
    forbidden actor — is dropped (debug `… <type> <id> by <login> is
    outside project 'p' org/repo/actor rules, skipping`), summary `ghapi2db
    repo events: filtered out N repo(s) and N event(s) outside project 'p'
    org/repo/actor rules`. Without a `projects.yaml` or an owning enabled
    project nothing is filtered (`filter: none (…)` with debug). Before this
    a repository that moved out of the project's organisation — `gha_repos`
    keeps it under its historical name — got its current events restored
    into the project database although `gha2db` would have skipped them
    (discovered by the `reconcile_dbs` filter statistics on production). Paging follows the `Link: next`
    header only, up to page 3 (GitHub answers 422 for page 4): the live feed
    is ordered by id — which is no longer monotonic in time — and filtered
    after pagination (a "full" page holds 84–96 events while more follow), so
    neither a short page nor an old event on a page ends it; every event of a
    fetched page is written, months-old ones included. An event whose `repo`
    object GitHub blanked (a fork into a private repository) is attributed to
    the feed's repository; a feed carrying an untracked repository id is
    skipped with a `WARNING`, 404/410 silently. Restored ids go to the
    targeted postprocess.
    Summary: `ghapi2db repo events: processed N repos, P pages, checked C,
    restored R` + `… restored events by type: ForkEvent 1, IssuesEvent 3, …`
    (sorted); with `GHA2DB_DEBUG`: `… restored <type> <id> (<time>)` and
    `… page N: E events, oldest <time>, restored so far R` per repo.
  * Issues and pull requests sweep (2026-09-14, Go and Rust alike — gaps
    report P1-C): a pass `ghapi2db issues prs` (`GHA2DB_GHAPISKIPISSUESPRS`
    disables it) running right after `repo events` and before the classic
    `events` pass, for every repository the heartbeat finds (`REPO=` mode
    too). Since 2024-10-17 GitHub ships a 5-field `pull_request` stub
    (`url`, `id`, `number`, `base`, `head`) in `PullRequestEvent` payloads, so
    gha2db leaves `gha_pull_requests` rows with `created_at = 0001-01-01`
    (168k rows / 38k PRs on the kubernetes DB, 16k PRs stub-only). The pass
    first sweeps those rows from the database (`created_at < 1900-01-01`, by
    repository id — rows written under the historical names of a renamed
    repository included): one `GET /repos/{o}/{r}/pulls/{n}` per stub PR (the id must match, else
    `WARNING: … pull request N is X on GitHub, Y in the database, skipping`),
    every stub row of the PR is upgraded in place with the current object
    (`ghawriter::upgrade_pull_request_stubs` / `lib.UpgradePullRequestStubs`
    — all columns except the GHA-delivered `base_sha`/`head_sha`, plus
    assignees, requested reviewers, milestone insert-ignore, actor upserts,
    hide.csv), and when the PR has no `gha_issues` row at all `GET
    /issues/{n}` attaches one to its newest event (`gha_issue_insert(…,
    ignore = true)`: the issue view of a PR carries the PR's milestone and
    assignees, whose rows for that event were just written — bug 64). Every
    request of a restore pass goes through `GhClients::call()` / Go
    `ghClients.do()`, which takes the token with the most remaining points
    **as seen in the `X-RateLimit-*` headers of the answers** (`GET
    /rate_limit` no longer reflects the real usage — it reported 5000 for
    tokens whose answers said 0), excludes exhausted tokens until their reset
    and repeats a "rate limit exceeded" request with the next token — the
    old one-token-per-repository choice drained a single token in ~4 min on
    a sweep costing one request per stub PR and skipped the rest of the
    repository as "rate limited" while 45 of 49 tokens were idle (bug 65,
    `issues_prs_requests_rotate_through_the_tokens`,
    `issues_prs_exhausted_token_is_retried_on_the_next_one`). Then,
    only when the
    heartbeat shows issue/PR updates since the recent date (or without a
    heartbeat), it lists `GET /repos/{o}/{r}/issues?state=all&since=<recent>
    &sort=updated&direction=asc&per_page=100` (`Link: next`, 10-page cap) and
    for every object **the database does not know** (issues: no `gha_issues`
    row by id; PRs: no non-stub `gha_pull_requests` row of repo id + number)
    writes
    GHA-shaped events with the gha2db writer: `IssuesEvent`/`PullRequestEvent`
    `opened` at `created_at` by the author and `closed` at `closed_at` by
    `merged_by ?? closed_by ?? user` (PRs fetched with `GET /pulls/{n}`; the
    payload carries both the issue and the pull request object, so the
    pull request writer's milestone insert is insert-ignore — both objects
    carry the same milestone and the issue writer has just written it for
    the event; bug 67). Ids are
    deterministic (`2^48 + 28e12 + 2·issue_id + {0,1}`, `2^48 + 32e12 +
    2·pr_id + {0,1}` — `delete_artificial.sql` covers them), so re-runs are
    idempotent; known objects are left to the `events` pass (state fixes),
    `reopened` is not synthesized. Restored and upgraded event ids go to the
    targeted postprocess. Summary: `ghapi2db issues prs: processed N repos, P
    pages, checked C, restored R` + `… restored events by type: …` + `…
    upgraded U stub rows of V pull requests, attached W issue rows`; with
    `GHA2DB_DEBUG`: `… N pull requests with stub rows`, `… pull request N (ID):
    upgraded K stub rows, issue row attached: true|false`, `… synthesized
    <type> <action> <id> (<time>)`, `… page P: N objects, synthesized so far
    R`, `… no issue or PR updates since <recent>, listing skipped`.
  * Commits by SHA (2026-09-14, Go and Rust alike — gaps report P3-B): the
    commits pass enriches only what `Repositories.ListCommits` returns — the
    default branch inside the autofetch window — so `gha_commits` rows
    restored by `get_repos` from other branches or with older dates (`author_id`
    / `committer_id` 0 or NULL; 5–12 % of a day's commits on `allprj`) stayed
    without GitHub ids. After the listing, every repository now fetches its
    recent (`dup_created_at >= recentDt`) id-less commits one by one with
    `GET /repos/{o}/{r}/commits/{sha}?per_page=1` (distinct SHAs, newest first,
    `maxCommitsBySHA` = 1000 per repository and run — `… more than 1000 recent
    commits without author/committer id, fetching the newest 1000 by SHA` —
    with `GHA2DB_DEBUG` `… N recent commits without author/committer id,
    fetching by SHA`) through the answer-driven token picker (bug 65) and the
    restore passes' error handling (`… commit <sha>: rate limited, reset in …,
    skipping`, `Warning: commit not found: <repo> <sha>` on 404/410) and runs
    the same `processCommit` enrichment on the answer; skipped in
    `DTFROM`/`DTTO` mode. Summary line `GH Commits by SHA API calls: N,
    id-less commits: M, with author: A, with committer: C`. On the way bug 66
    was fixed: `processCommit` recorded `gha_actors_emails`/`gha_actors_names`
    rows under actor id **0** for every commit GitHub attaches no user to
    (3788/6648 rows on prod `gha`); the identity upserts are now skipped for
    a missing author/committer id.
  * `GHA2DB_GHAPI_RATE_LIMITS_CACHE` (new, in Go and Rust, default `5`, `0`
    disables): `GetRateLimits`/`get_rate_limits` polls all tokens
    **concurrently** (was: one sequential `/rate_limit` round trip per token
    before *every* API call — ~5 s per call with the 49 production tokens, bug
    54) and caches the answer for that many seconds; each served call
    decrements the hinted token's cached points by one (that is what the
    caller is about to spend), cached durations shrink by the elapsed time,
    and the cache is bypassed (GitHub polled again) when it says the best
    token has `GHA2DB_MIN_GHAPI_POINTS` or fewer points left, when its reset
    already passed, when the token count changed, and right after a rate
    limit/abuse error (`HandlePossibleError` drops it). Durations are computed
    against one common "now" after the poll, so equally loaded tokens tie
    exactly and the first one wins the hint (before, the last polled token
    won ties by a few microseconds). The compat harnesses of `ghapi2db` and
    `sync_issues` run with the cache disabled (so the asserted `/rate_limit`
    request counts stay deterministic) plus five `rate_limits_cache_*`
    scenarios with it enabled.
  * GitHub API failures (2026-12-04, in Go and Rust). Before, an error
    `HandlePossibleError` has no rule for (HTTP 500/503/504, `401 Bad
    credentials`, a call without any answer) ended `ghapi2db` at once with exit
    status 0 (`... non fatal, exiting 0 status`): every repository and pass
    after it was lost without a trace (21 times in 20 projects in one week of
    production logs; the provisioning of 2026-12-04 lost the whole issue
    events history of a project that way). Now:
    * The three old loops (commits listing, issue events listing, pull
      request get) use `ClassifyPossibleError` / `classify_possible_error`,
      which never ends the process: an HTTP 5xx answer → `Server Error (<api>)
      for <cfg>: <err>`, no answer → `Network error (...)`, any other error
      without a rule → `API error (...)`. Such a call is tried again, up to
      `GHA2DB_MAX_GHAPI_RETRY` tries (default 6) with pauses of 2, 4, 8, ...
      seconds, at most `GHA2DB_MAX_GHAPI_WAIT` (default 10: 34 s in total), and
      `Recovered (<api>) for <cfg> after N retries` is printed when it then
      works. "301" in the error text means a moved repository only when the
      HTTP status is 301 (the text names the URL: a 503 for `pulls/30108` was
      reported as `Moved Permanently`).
    * `apiPage` / `api_page` (every restore pass, the events feed, the
      issues/PRs sweep) does the same for HTTP 5xx, 401 and calls without an
      answer: `<info>: status N, retry i/n`, `<info>: error: <err>, retry i/n`,
      `<info>: recovered after N retries` (they were `status N, skipping` and
      `error: ..., skipping`: the rest of that repository's pass was skipped).
    * A call that still fails is given up and the run goes on with everything
      else. A pull request that cannot be read no longer ends its repository
      (`Error: getting the PR failed N times, its events are kept: <cfg>`) and
      is not asked for again for its next events in the same run.
      The last line of the run names what was lost: `ghapi2db: N GitHub API
      call(s) failed after all retries, the data may be incomplete: <the first
      10 in alphabetical order> and M more`, and the exit status is 3.
      `gha2db_sync` runs `ghapi2db` as non-fatal: the sync goes on and logs
      `Error executing ghapi2db: exit status 3`.
    * After 10 calls were given up in one run a failing call is not tried
      again (`ghapi2db: 10 GitHub API calls failed after all retries, from now
      on a failing call is not tried again`, then `<info>: status N, not tried
      again`), so a run during a GitHub outage does not wait through the
      pauses for every call it makes.
    * Not changed: rate limit and abuse handling, a plain 403, other 4xx in
      `apiPage` (`status N, skipping`), licenses and languages, GraphQL (stars,
      heartbeat), and `sync_issues` (it still uses `HandlePossibleError`).
  * Go⇄Rust tests: `cmd/ghapi2db/tests/compat.rs` — 166 scenarios, each side on
    a scratch database (`full_structure.sql` + seeded events/repos/actors)
    against its own scripted fake GitHub REST + GraphQL server: skip-all;
    licenses (found / not found / already set / force / debug `Stringify`
    output / 403 retried then given up / other errors and `null` bodies / low
    points wait, abort and fatal / budget refresh / MT); languages (found,
    empty, not found, force, zero sum, errors, abuse, hangup, low points, MT);
    events (new issue + PR, unchanged state, changed state/title, renamed,
    unknown type, missing fields, duplicate id, paging stop at old events, two
    pages, empty page, date ranges, single issue / milestone / repo filters,
    skip issues or PRs, 404 repo, abuse then ok, server errors exhausting
    retries / fatal, GitHub API failures (503 then the page in the events,
    commits and restore passes, a pull request given up while the other events
    are kept and asked for once, one repository failing while the others are synced, no answer and
    unknown errors, 401, the number 301 in a URL, a failed pass followed by all
    the others, the limit of ten lost calls), low points wait then abort, PR fetch
    errors, GitHub debug output, MT with many repos); rate limits cache (one
    poll per token with the hinted token serving every call, token switching
    driven by the decremented cached points incl. the tie → shorter reset rule,
    re-poll after the reset wait, abuse invalidation, disabled → poll before
    every call); commits (autofetch range,
    no `gha_commits`, no autofetch, `DTFROM`/`DTTO`, author name mismatch and
    missing users, shared affiliations DB, hidden actors, paging and progress,
    error paths, MT, by-SHA enrichment of id-less commits incl. the
    per-request token pick, all-tokens-exhausted skip and the 1000-per-repo
    cap); restores (all three comment kinds, targeted postprocess,
    raw-event reuse incl. ambiguous / unverifiable candidates, backwards
    commit-comment walk, paging, idempotent rerun, malformed / id-less repos,
    404/410/500/rate-limit/abuse/hangup/unreachable-API paths, plain 403
    give-up, fatal mode, `GHA2DB_SKIPPDB`, hidden actors, rate refresh every 20
    repos, MT; reviews with PR-list stop and paging; forks incl. present / old
    / paging; releases with assets, uploader fallback, `published_at` fallback,
    prerelease; stars over GraphQL with two pages, skipped edges, no token,
    HTTP 500 / GraphQL errors / 429 Retry-After / 403 X-RateLimit-Reset,
    `null` page cursor / edges / node fields / `data`, next-token fallback,
    hash id conflict; all passes in order); scope (12 `scope_*` scenarios:
    heartbeat gates of every pass incl. the stars snapshot rule, exact GraphQL
    body, one heartbeat for several passes, current/historical names and
    shared ids, not-found / moved / renamed / archived / malformed repos,
    fail-open on 500 / path-less errors / 429 → next token / no token,
    `RESOURCE_LIMITS_EXCEEDED` batch splitting, 121 repos → 3 batches, the
    legacy flag and the `REPO=`/`DTFROM` bypasses, the stars gate ignoring
    counter-less GHA rows); repo stats (7 `repo_stats_*` scenarios: snapshot
    from the heartbeat with zero REST calls, refresh of the same anchor row
    across runs and renames, in-place upgrade of GHA stub rows, the newest
    event under any name as the anchor incl. artificial ids, `REPO=` / legacy
    scope / unknown heartbeat → `GET /repos/{o}/{r}` with go-github's `Accept`
    header, untracked id warning and 404 → unavailable); repo events (11
    `repo_events_*` scenarios: a mixed six-type page written with native ids
    into `gha_events`/`gha_issues`/`gha_issues_labels`/`gha_comments`/
    `gha_pull_requests`/`gha_forkees`/`gha_payloads`/`gha_actors`, a page
    without `Link: next` ending the feed, a second run finding everything
    present plus an `event id collision`, paging that follows `Link: next`
    through short (96/94/84) pages holding a 2010 event and stops at the
    3-page cap, an untracked feed id and a 404, an event with an empty `repo`
    object attributed to the feed's repository, `REPO=` with
    hide.csv anonymisation, the gha2db actor filters
    (`GHA2DB_ACTORS_FILTER/ALLOW/FORBID`), the heartbeat "no activity" gate
    incl. the star-count signal, the project org/repo rules of a tempdir
    `projects.yaml` (`GHA2DB_LOCAL`): an out-of-org repository whose feed is
    never requested, an event under the repository's former name dropped,
    the project's `env` actors filter applied unless `ENV_SET`, `regexp:`
    rules hitting and missing, no owning enabled project and no yaml at all
    filtering nothing, and the targeted postprocess filling
    `gha_texts` from the restored ids); issues/PRs sweep (9 `issues_prs_*`
    scenarios: stub rows upgraded from `GET /pulls/{n}` with the issue row
    attached and no synthetic events, a listing synthesizing unknown issues
    and PRs (opened/closed rows in the new id bands, payloads, labels,
    assignees, reviewers, milestone), an idempotent second run leaving known
    objects alone, rows under a renamed repository's historical name found
    by repository id, the heartbeat gate skipping quiet listings while the
    stub sweep still runs, hidden actors and the actor filters, id mismatch /
    404 / id-less / unparsable objects, `Link: next` paging, and the targeted
    postprocess); renamed repositories (14 `rename_*` scenarios: a tracked new
    name followed silently with its `gha_repos`/`gha_orgs` rows, a user-owned
    or id-less owner without an organization, a name outside the rules →
    one warning and the feed still written, the warning repeated once per run
    after the new name became the database name, one warning for all passes
    of a process with every request under the new name, the exclude list
    stopping every pass incl. the ungated date range mode, no tracked name at
    all → silent and feed skipped, a new name known under another id → the
    database name kept, no heartbeat → nothing followed, and the name by
    time: feed events, restored comments / reviews / forks / releases with
    their issue and PR ids, synthetic and timeline issue events on both sides
    of the rename, a star stored under the old name not restored again over
    two runs, and a repository without archived events → the current name).
    Compared: exit
    code, stdout (durations, now-derived ids and timestamps, API URL and binary
    path masked; multiset for MT and where Go's map order shows), `Error:`
    stderr lines, the full database contents and the API request log (method,
    path, query, `Accept`, token, GraphQL bodies).
  * Deviations: repos, `Unique repos` / language maps and the langs debug output
    are processed / printed in sorted order (Go: random map order); the GC
    heartbeat is a no-op; an MT abort joins the in-flight workers first;
    `Timestamp` drops non-`Z` offsets like go-github; the 200-byte GraphQL error
    snippet is lossy UTF-8; `%T` names and JSON decoder wording as for
    `sync_issues`; the GraphQL POST sends `User-Agent: Go-http-client/1.1` and
    no `Accept` header like Go's `net/http`.

* `gha2db`
  * `cmd/gha2db/gha2db.go` → `src/main.rs` (hour loop, `getGHAJSON` download /
    gunzip / split / parse, `parseJSON`, retries, `today`/`now` arguments, the
    deferred `refreshCommitRoles` / `updateCommitRoles`), the shared
    `devstatscode::ghawriter` (since 2026-09-14 the writer lives in the lib —
    Go: root-package `ghawriter.go` — so `ghapi2db` can write GitHub API
    events with exactly the gha2db semantics): `ghawriter/writer.rs`
    (`writeToDB` / `writeToDBOldFmt` and every payload writer),
    `ghawriter/db.rs` (lookups, actor / repo / org / milestone / forkee /
    branch / label / comment / review / release / pages / commit-roles rows,
    the shared `(email,name) → actor` cache, `eventExistsCollision`);
    `src/roles.rs`,
    `src/gz.rs` (Go `compress/gzip` error texts: `EOF`, `unexpected EOF`,
    `gzip: invalid header`, `gzip: invalid checksum`) on top of
    `devstatscode::gha` — the port of `gha.go`: serde structs with Go
    `encoding/json` semantics (unknown keys ignored, `null` → zero value,
    `*Dummy` presence markers, RFC 3339 times kept with their offset and Go's
    `parsing time … cannot parse …` texts), `ActorHit`, `RepoHit`,
    `MakeOldRepoName`, the `*OrNil` helpers and `gha_test.go` as unit tests.
    Same arguments (`date_from hour_from date_to hour_to [orgs [repos]]`,
    `today`/`now`, `regexp:` filters, comma lists with spaces), same knobs
    (`GHA2DB_ST`/`GHA2DB_NCPUS`, `GHA2DB_OLDFMT`, `GHA2DB_EXACT`,
    `GHA2DB_EXCLUDE_REPOS`, `GHA2DB_EXCLUDE_ORGS`,
    `GHA2DB_ACTORS_FILTER`/`ALLOW`/`FORBID`,
    `GHA2DB_JSON`, `GHA2DB_NODB`,
    `GHA2DB_HTTP_RETRY`, `GHA2DB_HTTP_TIMEOUT`, `GHA2DB_SKIP_DATES_YAML`,
    `GHA2DB_REFRESH_COMMIT_ROLES`, `GHA2DB_AFFILIATIONS_DB`, `GHA2DB_LOCAL`,
    `GHA2DB_DATADIR`, `GHA2DB_DEBUG`, `hide/hide.csv`), same stdout lines
    (`Working on` / `Skipped` / `Opened` / `Decompressed` / `Split` / `Parsed:`
    / `Retry(n)` / `Gave up on` / `event id collision` / `Final threads join
    (processed n)` / `n remain:` / `All done:` / `Time:`), same `jsons/` files
    (`<hour unix>_<event id>.json`, `error_<hour>-<i>-<n>.json`) and the same
    rows in every `gha_*` table.
  * `GHA2DB_GHARCHIVE_URL` (new, in Go and Rust): overrides the
    `http://data.gharchive.org/` base URL (tests point it at a fake server).
  * OpenDigger, the second event source (2026-12-04, Go and Rust; the code
    sits next to the GH Archive loop in `cmd/gha2db/gha2db.go` / `src/main.rs`,
    which is unchanged). OpenDigger publishes a GH Archive compatible hourly
    archive of the public GitHub events it observed
    (`https://gharchive.open-digger.net/YYYY-MM-DD-H.json.gz`, first hour
    2026-09-06 00:00 UTC, an hour holds the events *observed* in it, about an
    hour after the hour ends, sometimes days later; hundreds of MB an hour).
    After its GH Archive hours every run reads OpenDigger hours too and stores
    each event the database does not have yet, so the database gets the union
    of both archives (same writer, same event ids: an id that exists is
    skipped). Nothing is shared between projects.
    * Settings: `GHA2DB_OPENDIGGER_URL` (Ctx `OpenDiggerURL`, default
      `OpenDiggerURL` in `const.go` / `consts.rs`) and `GHA2DB_SKIP_OPENDIGGER`
      (Ctx `SkipOpenDigger`: GH Archive only). Constants: `OpenDiggerFirstHour`
      (no earlier hour is ever requested), `OpenDiggerMaxAgeHours` = 168,
      `OpenDiggerLookbackHours` = 168, `OpenDiggerTimeoutFactor` = 5. The pass
      also needs database output and the 2015+ format.
    * Progress: table `gha_parsed_opendigger(dt)`, one row per OpenDigger hour
      read to its end (what `gha_parsed` is for GH Archive), created by
      `gha2db` when missing. The first run on a database also records the hour
      before its first OpenDigger hour: the place where OpenDigger ingestion
      starts there.
    * Hours of a run (`openDiggerHours` / `opendigger_hours`): first the hours
      not recorded yet between that place and the requested range — every hour
      after the newest recorded one (OpenDigger continues where it left off,
      whatever GH Archive hours the run was asked for) and the gaps below it
      that are at most 168 hours older — then the requested range itself from
      the first OpenDigger hour on, recorded or not (like GH Archive hours).
      Nothing before a database's first OpenDigger run is read unless a range
      asks for it.
    * One hour: `404` = not published (quiet, not recorded, asked for again by
      the next run); any other answer, a failed request, a broken gzip
      stream or a reached time limit is tried `GHA2DB_HTTP_RETRY` times and
      then left for the next run — never fatal. Time limits of an attempt
      (`openDiggerLimits` / `opendigger_limits`): the answer has to start
      within the GH Archive limit (attempt number * `GHA2DB_HTTP_TIMEOUT`
      minutes), the whole file gets 5 times as long (15, 30, ... minutes by
      default: a file is 400-600 MB, a limit of 3 minutes for all of it
      fails on a link below about 3 MB/s per download). The file is read as
      a stream, only the events of the
      project's repositories and actors are kept and they are written when
      the stream ended cleanly (every 5000 kept events at the latest), so
      memory stays at tens of MB. An event created more than 168 hours before
      the hour of its file is not stored (pushes arrive up to about 2 days
      late; GitHub also stamps some events with a creation time months back).
      One event is written by one thread at a time (`odEventLocks` /
      `OD_EVENT_LOCKS`, by event id): the shared writer checks that an id
      does not exist and then inserts it, and the hours of a run are read in
      parallel. Real files do not repeat an event; the run does not stop if
      they ever do.
    * One activity, one event: by the time OpenDigger delivers an event a
      restore pass may have stored the same activity — `ghapi2db` as an
      artificial event with a deterministic id (class base + object id),
      `get_repos` as a restored push holding the commits. Such a native event
      is not stored again (`restoredTwin` / `restored_twin` with lib
      `ArtificialTwinID` / `eventid::artificial_twin_id`): comment, review
      comment and commit comment `created`; review `created`; fork; release
      `published`; issue and pull request `opened`; `closed` / `merged` when
      the artificial closing is at most 300 s away (an object can be closed
      more than once); a push whose head commit is under a restored push.
      Other actions of the same objects (reopened, labeled, review updated or
      dismissed, ...) and all other events are stored. The GH Archive pass and
      the `ghapi2db` events feed do not apply this rule.
    * Derived tables: at the end of the pass the events it stored get the
      targeted postprocess (`lib.RunEventIDsPostprocess` /
      `restore::run_event_ids_postprocess` with
      `util_sql/postprocess_{texts,labels,issues_prs}_ids.sql`, like the
      events the `ghapi2db` events feed stores): OpenDigger events arrive
      late and the regular postprocess of `structure` links only issues and
      pull requests with ids above the ones it linked before. Not fatal: when
      a script is not there the pass says `OpenDigger: targeted postprocess
      not run for N event(s): <script> is not available`; with an empty
      `gha_texts` (provisioning) the full rebuild of `structure` does it.
    * Lines: `OpenDigger: N hour(s) to check: <first> - <last>, M before the
      requested range`, `OpenDigger parsed: <url>: N JSONs, found F matching,
      events E, already restored R, too old O`, `OpenDigger: <url>: attempt i
      of n: <request not completed|HTTP status N|broken stream|time limit
      reached>`, `OpenDigger:
      <url>: not fetched, the hour stays pending`, and the summary
      `OpenDigger: P hour(s) processed, A not available, F not fetched; ...`.
    * Tests: unit tests in both languages (hours of a run, age guard, stream
      outcomes against a local server, hand-over and flush, time limits, the
      event locks, twin ids, the postprocess without its scripts), 18
      `opendigger_*` Go⇄Rust cases with a second fake archive (the other
      cases run with
      `GHA2DB_SKIP_OPENDIGGER`); the time limits case needs about two minutes
      (a slow server, `devstats_compat::gharchive::SlowArchive`), the retry
      case up to 40 seconds (the wait before a second attempt is random).
  * Native event id bands (2026-09-18, Go `eventid.go` / Rust `eventid.rs`,
    used by the shared writer for gha2db archives and the ghapi2db `repo
    events` feed alike): GitHub restarted its event id sequence on
    2025-10-09 and now runs two parallel ones (issues / PRs / comments /
    reviews / forks / stars / releases / ... and a separate
    `PushEvent`/`CreateEvent`/`DeleteEvent` one), so new ids collide with
    2016-2025 ids and with each other and the writer had to drop the newer
    event (`event id collision` line). Since the compiled-in epoch
    (`NativeIDBandRules[0].Since` / `NATIVE_ID_BAND_RULES[0].since`, first
    rule whose `Since <= created_at` wins, none = band 0 = the raw id) the
    stored id is `raw GitHub id + band * 10^12` (`NativeIDBandBase`): band 1
    for the first family, band 2 for `Push`/`Create`/`Delete`, so `id / 10^12`
    is the band and `id % 10^12` the GitHub id; all bands stay below `2^48`
    (281 fit), i.e. inside the "native" class every id-classifying code path
    (merge_dbs, reconcile_dbs, the artificial-id resolvers) already treats as
    plain event ids. History before the epoch is untouched, `gha_events.id`
    and all 23 `event_id` columns of one event carry the same banded value,
    ghapi2db's targeted postprocess (`stats.eids`) uses it too. If GitHub
    changes its sequences again (the megacheck `eventids` section watches
    for banded-id collisions), **prepend** a rule with a newer `Since` and
    never-used band numbers to both lists - bands are never reused so old
    rows keep their meaning.
  * Go⇄Rust tests: `cmd/gha2db/tests/compat.rs` — 60 scenarios, each side on
    a scratch database against its own fake GH Archive server
    (`compat/src/gharchive.rs`) serving gzipped fixtures cut from real hours
    (`compat/fixtures/gha2db/`: 2013 and 2014 old-format hours, 2015, 2020,
    2025 new-format hours, a 2012 hour with the `2012/03/11 12:00:00 -0700`
    time format, an empty hour): usage / bad dates / reversed range / bad
    regexps / skip-dates file (missing, from the data dir, bad yaml, skipped
    hours); org, repo, full-name, `GHA2DB_EXACT`, `regexp:`, exclude, actor
    allow / forbid / disabled filters and hidden actors; every 2025 event type;
    debug output; `GHA2DB_JSON` (with and without `jsons/`), `GHA2DB_NODB`;
    reruns and id collisions (new and old format); old-format hours and their
    `-07:00`/`-08:00` wall clocks; old-format JSON decoded as new format;
    broken JSON recovery (`devstatscode::broken_json`: lines with NUL padding,
    events glued together, cut events, garbage, invalid UTF-8 — the 2023-05-14
    19:00 damage — in both formats; undecodable chunks logged and skipped,
    saved as `jsons/error_*.json` only with `GHA2DB_JSON` and best effort,
    never fatal); empty hour, 404, empty / 3-byte bodies;
    truncated / bad-checksum / corrupted .gz parsed from the bytes that did
    inflate after the last retry; retries that recover,
    dead archive and hang-ups; single- and multi-threaded ranges, `runGC`
    heartbeat every 24 hours, `today`/`now`, `TZ=Europe/Warsaw`; commit roles
    refresh / update with hidden actors and an empty table; the shared
    affiliations DB. Compared: exit code, stdout (durations, `n remain:`
    lists, GC lines, now-derived stamps, archive URL, binary path and database
    names masked; multiset in MT mode), `Error:` stderr lines, the full
    database contents (+ affiliations DB), the archive request log and the
    `jsons/` files.
  * Deviations: the `n remain:` list is printed sorted (Go: map order); the
    `runGC` memory lines carry RSS-based numbers and `#gc:0`; decoder wording
    (serde vs jsoniter) in `Error(<hour>):` / `Cannot unmarshal:` lines;
    connection errors read `Get "<url>": <error>` with the Rust client's
    wording, `flate:` texts of corrupted streams differ; invalid UTF-8 in an
    echoed JSON is replaced by U+FFFD; `%v` of a zero-offset non-UTC zone
    prints `+0000 UTC`; an invalid `regexp:` argument fails with an `Error:`
    line (Go: bare `regexp.MustCompile` panic; both exit 2 and both still
    print the deferred commit-roles lines).

* `api`
  * `cmd/api/api.go` → `src/main.rs` (the HTTP server: `requestInfo`, the
    jsoniter-like body decoder — first JSON value only, trailing input
    ignored, `null` → zero payload, case-insensitive `api`/`payload` keys,
    duplicate keys last-wins —, `handleAPI` dispatch with the `Request:` /
    `Request(exit[, N bg runners]):` log lines, rs/cors `AllowAll`
    (preflight → 204 without a body), `checkEnv`, `readProjects`, the
    `SIGINT`/`SIGUSR1`/`SIGALRM` → `Exiting due to signal <name>` exit 1
    handler), `src/common.rs` (projects / name→db state, the three caches,
    `handleSharedPayload`, `getPayloadStringParam` /
    `getPayloadStringArrayParam`, `timeParseAny` with Go's `time.Parse`
    digit-width rules, `periodNameToValue` (`range:from,to` manual periods,
    `maxDt` = yesterday's midnight), `ensureManualData` (runs `calc_metric`
    when a manual range has no data — synchronously, or in the background with
    `bg`: at most 3 runners, `configuration already running in background
    (…)` / `too many background calculations: N`), tag lookups, metric and
    period maps), `src/handlers.rs` (the 17 APIs: `Health`, `ListAPIs`,
    `ListProjects`, `RepoGroups`, `Ranges`, `Countries`, `Companies`,
    `Events`, `Repos`, `CumulativeCounts`, `CompaniesTable`,
    `ComContribRepoGrp`, `ComStatsRepoGrp`, `DevActCnt` (+ repository mode on
    the `gha` database), `DevActCntComp`, `SiteStats` (4 parallel queries,
    cached per database for 36 h, one calculation at a time),
    `GithubIDContributions` (3 parallel queries on `allprj`)). Same `POST
    /api/v1` protocol, same JSON bodies (jsoniter-compact: `<>&` escaped,
    nil slices → `null`, Go field order), same `{"error":"API '<name>': …"}`
    texts and status codes, same stdout log lines (`<API>(exit): project:…
    db:… payload: map[…] err:…`, cache hits / expiries with their TTLs,
    `Calculated manually:` + the `calc_metric` output, `ExecCommand` failure
    dumps), same required environment (`PG_PASS`, `PG_PASS_RO`, `PG_USER_RO`,
    `PG_HOST_RO` → `Error: '<VAR> env variable must be set'` exit 2), same
    `projects.yaml` lookup (`GHA2DB_PROJECTS_YAML`, `GHA2DB_LOCAL`,
    `GHA2DB_PROJECTS_OVERRIDE`).
  * `GHA2DB_API_HOST` (default `0.0.0.0`) / `GHA2DB_API_PORT` (default
    `:8080`, a colon is prefixed when missing) — new in Go and Rust: the
    listen address (the Go server used a hard-coded `:8080`).
  * Go⇄Rust tests: `cmd/api/tests/compat.rs` — 17 scenarios (≈330 requests),
    both servers started on free ports against scratch databases
    (`dbtest_api` with every series/tag/GHA table the APIs read, an empty
    schema-only database, and the fixed-name `gha` / `allprj` databases the
    `kubernetes` project and `GithubIDContributions` insist on — created
    only when absent or marked as harness-owned) with a fake `calc_metric` on
    `PATH` recording its arguments and environment. Compared per scenario:
    every raw HTTP response (status line, headers with `Date` masked, body —
    JSON canonicalized only where Go's output has random map order), the
    stdout log (ports, cache timestamps, `YYYY-MM-DD H` stamps and decoder
    wording masked; sorted only for the parallel / background scenarios),
    `Error…` / `panic: stacktrace:` stderr lines, the recorded `calc_metric`
    calls and the exit code or signal. Scenarios: lists / health / project
    lookup (missing, disabled, non-existent database, `GHA2DB_PROJECTS_
    OVERRIDE`), HTTP edge cases (GET / HEAD / PUT / DELETE, query strings with
    `<`, 404s, CORS preflight variants, multiple / empty / unicode
    `User-Agent`) and 25 malformed bodies, tag lists, `Repos` / `Events` with
    every parameter error, `CumulativeCounts` / `SiteStats` (+ cache hits and
    a missing database; an expired `SiteStats` value served while it is
    recalculated, one calculation for concurrent requests, the countries /
    companies edge cases checked against the original queries),
    `GithubIDContributions` with and without `allprj`,
    the three company APIs, `DevActCnt` (51 cases: quick ranges, github_id
    filter, countries, repo groups, metrics, manual ranges with every error),
    `DevActCnt` on `kubernetes` incl. repository mode and `Approves` /
    `Reviews` (33), `DevActCntComp` (31), a failing manual calculation,
    background runners (already running, limit of 3, a new run after they
    finish), a failing background run, startup failures (each required
    variable, missing / broken / alternative `projects.yaml`, port in use,
    non-numeric port) and the four signals.
  * Deviations: the JSON decoder's error text (jsoniter vs serde; the status,
    the `{"error":"API 'unknown': …"}` shape and the log lines are the same);
    `ListProjects` lists `projects` and `ComStatsRepoGrp` the `values` keys in
    a fixed order (Go: random map order); cache-hit log lines print the entry
    time (Go prints `time.Time` internals `{wall:… ext:… loc:…}`); the order
    of the parallel SQL error dumps (`SiteStats`, `GithubIDContributions`)
    and the `N bg runners` count right after a background submission are
    scheduling dependent on both sides; a fractional `shdev` value scanned
    into a count reads `to a int64` (Go: `to a int`); when several required
    parameters are missing the first one in a fixed order is reported (Go:
    random map order).

## Bugs found in the Go code and fixed in both implementations

* `tsplit`: errors were printed to **stdout** with exit code **0**; now stderr
  and exit 1. `SIZE=0` panicked (division by zero) and negative sizes
  produced empty output; now `SIZE` must be positive. A different number of
  link and image lines was silently accepted (misaligned output); now an error.
* `replacer`: the `REPLACEFROM` bound error said "filename length"; it is the
  file's length.
* `lib`: `FatalNoLog` ignored `NO_FATAL_DELAY` (always slept 60 s);
  `EnvReplace`/`EnvRestore` truncated values containing `=`; an unparsable
  `GHA2DB_STARTDT`/`GHA2DB_POSTPROCESS_FROM|TO` dead-locked the process
  (`Printf` → `ctx.Init` → `TimeParseAny` re-entering the init `sync.Once`).
* `splitcrons`: `WEIGHT_POWER=NaN` passed the range check (`NaN < 0` and
  `NaN > 4` are both false) and made every weight `NaN`; now rejected.
* `lib` `ProcessTag` (`tags`, `gha2db_sync`): when `truncate t<series>` hit the
  500 ms lock timeout (a reader was using the table — the normal case), the
  `delete` fallback was issued on the same, already aborted transaction and
  failed with `current transaction is aborted`, killing the run (exit 2)
  instead of falling back; now the transaction is rolled back and a new one
  begun first.
* `lib` `ReadFile`: the `/shared/` fallback messages (`lib.ReadFile('…'): ok`
  in debug mode, `lib.ReadFile('…'): error: …`) had no trailing newline, so
  the next output line was glued onto them.
* `runq`: with 100 or more result columns the header names lost the wrong
  number of characters (the `c<index>` suffix length was assumed to be one or
  two digits: `c1011`, `c1021`… instead of the column names); a `%` in a data
  value was printed as `%%` (the value was `%`-escaped and then printed with
  `Printf("%s")`, which does not interpret it); a `qr` parameter with fewer
  than three comma-separated parts panicked (index out of range) — now a
  fatal `qr parameter must be 'period,from,to'` error.
* `vars`: environment variables whose value contains `=` (`PATH`-like lists,
  `KEY=a=b`) were exposed to the `$NAME` replacements truncated at the second
  `=` (the same `strings.Split(e, "=")` slip as in `EnvReplace`); a `loops`
  entry with fewer than four numbers or a `queries` entry with fewer than two
  strings panicked (index out of range), and a loop increment of `0` (or a
  negative one) looped forever while growing the output until the process ran
  out of memory — all three are now fatal errors naming the offending entry
  (`Loop definition should be array with 4 elements [n, from, to, inc], got:
  …`, `Loop increment must be positive, got: …`, `Query definition should be
  array with at least 2 elements [name, sql, columns...], got: …`).
* `lib` `HandleRowIsTooBig` (`columns`): the `Error handle row is too big …`
  message had no trailing newline, so the next output line was glued onto it.
* `devstats`: with `GHA2DB_CHECK_PROVISION_FLAG` a missing project database
  crashed the check (`sql: database is closed` — the `continue` re-ran the
  query on the connection just closed) instead of being counted as not
  provisioned; with `GHA2DB_SET_RUNNING_FLAG` the deferred clearing of the
  flag was attempted on every project, including the databases that do not
  exist, each retried 89 times with growing sleeps (about 67 minutes) before a
  fatal error — now only the databases where the flag was set are cleared.
* `lib` `GetProjectsList` (`devstats`, `website_data`): projects sharing the
  same `order` were reduced to one (a random one — Go map iteration) listed
  twice, so the other was never synced; now all are kept, ordered by `order`
  then name, with a `Warning: projects 'a' and 'b' have the same order N`
  line. The real `cncf/devstats` `projects.yaml` had `agones` and
  `kaischeduler` both at `order: 245` (fixed 2026-09-13: agones → 246,
  velero…sdc renumbered 247…256, every `order` unique again). `hide_data` had
  its own copy of the
  same ordering code (same effect: one of the two databases was never
  anonymized) and now uses `GetProjectsList`.
* `lib` `GetHidden` (Rust side only): the CSV field-count error was rendered
  with the pre-Go-1.10 wording (`… wrong number of fields (expected 1, got
  2)`); it is `record on line N: wrong number of fields` like Go.
* `website_data`: a project database without any forkee of the last three
  months made `select sum(fmax) …` return NULL and the tool died with
  `converting NULL to int is unsupported` (now `coalesce(sum(fmax), 0)`); the
  single-threaded mode (`GHA2DB_ST`) never set the `timestamp` of the
  generated files (`0001-01-01T00:00:00Z`); the month's star delta was
  computed by two identical consecutive queries (one removed).
* `webhook`: the `http.ListenAndServe` error was ignored, so a port already in
  use (or a bad `GHA2DB_WHHOST`) made the tool exit **0** silently — now a
  fatal error (exit 2); bodies shorter than 8 bytes (`payload=`) panicked on
  `sBody[8:]` (`401 webhook: payload too short` now); the error message was
  interpolated into `{"message": "%s"}` without JSON escaping, producing
  invalid JSON for every jsoniter error (they quote the input) — now
  `json.Marshal`ed; `unauthorized payload` was logged without a newline; the
  Travis key's `publicKey.(*rsa.PublicKey)` assertion was unchecked (a
  non-RSA key would panic — `invalid public key` now).
* `lib.PrettyPrintJSON` (used by `sqlitedb` for the exported JSONs and, more
  importantly, to decide whether a dashboard changed): jsoniter's
  `ConfigDefault` unmarshals into `map[string]interface{}` and marshals map
  keys in **random** order (50 different outputs in 50 calls) and turns every
  number into a float64 — so `sqlitedb` never recognised an unchanged
  dashboard: every `import_jsons_to_sqlite.sh` run rewrote every dashboard,
  produced `.was` files and a database backup, and the exported JSONs differed
  from run to run (`../devstats/util_sh/sort_json.sh` post-processing was
  needed). Now decoded with `UseNumber` (integers kept exact) and encoded with
  `encoding/json`'s `MarshalIndent` (sorted keys); the Rust port produces the
  same bytes.
* `merge_dbs`: the row-by-row insert passed the `*interface{}` scan pointers
  themselves to `lib.ExecSQL` (only the batch path dereferenced them), so
  `GHA2DB_QOUT` echoed `1:*interface {}:0xc000…` pointer addresses instead of
  the values (lib/pq still sent the right data because `database/sql`
  dereferences pointers). Now the values are passed.
* `ComputePeriodAtThisDate` (`time.go`) sliced `period[0:1]`/`period[len-2:]`
  and panicked with a Go runtime error on an empty or one-character period
  instead of reporting the `unknown period` fatal.
* `gha2db_sync` printed metrics with `%+v`, which rendered the `MetricSQLs`
  pointer as an address (`sqls:0xc000…`) — now a `String()` method prints the
  pointed-to list.
* `gha2db_sync` MT histograms: the final `for thrN > 0` join loop discarded the
  workers' results, so a tolerated failure's `wait_after_fail` requested by one
  of the last `thrN` histograms was never applied to `maxRes` (the closing
  sleep).
* `import_affs` `tzOffset`: `select extract(epoch from utc_offset) / 60 …` was
  scanned into `*int`; since PostgreSQL 14 `extract()` returns `numeric`
  (`120.0000000000000000`), which `database/sql` cannot convert to `int` — a
  fatal for every user with a non-empty `tz`. Now `(… / 60)::int`.
* `import_affs`: `GHA2DB_SKIP_COMPANY_ACQ=1` panicked (`assignment to entry in
  nil map`) in `mapCompanyName` as soon as any company was processed —
  `acqMap`/`comMap`/`stat` were only created when acquisitions were read. The
  maps are now always created.
* `import_affs`: the login-change propagation loop (`for login, prios := range
  loginAffs`) added new keys to `loginAffs` while ranging over it; Go does not
  guarantee whether such keys are visited, so the number of `new logins` /
  copied affiliations (and the resulting `gha_actors_affiliations` rows for
  correlated logins) differed between runs. Now a sorted snapshot is iterated
  until a fixpoint; Rust does the same.
* `import_affs` (bug 49, found while running the shared affiliations import on
  the test cluster with both binaries): `firstKey` returned a random map key,
  and the "pick first affiliation definition that lists most companies" loop
  ranged over a map — so for a login with several names, or several equally
  long affiliation definitions of the same source priority, every import
  stored a different choice (real `github_users.json`: 215 such names, 397
  such affiliation ties, 393 of them between different companies; ~100
  `gha_actors` rows and those companies flipped on every daily import). Both
  picks are now the smallest candidate (byte order), and acquisition regexps
  are tried in `companies.yaml` order (first match wins) instead of map
  order; Rust already behaved like this, the compat tests now compare
  `gha_actors.name` and the `updated actors` counters exactly.
* `calc_metric` single-threaded path: `from` later than `to` produced an empty
  range and `dta[0]` panicked with `index out of range [0] with length 0`
  (exit 2, no `gha_last_computed`); now nothing is computed (`All done.`,
  exit 0) like the multi-threaded path.
* `calc_metric` printed the options with `%+v` of `&cfg` — a pointer to a
  pointer, so only an address was shown; now the struct is printed.
* `lib` `ArtificialPREvent` (`sync_issues`, `ghapi2db`): the PR's milestone was
  inserted through `ghMilestone`, which read the *issue's* milestone
  (`ic.GhIssue.Milestone` / `ic.MilestoneID`) — a nil-pointer crash (exit 2)
  whenever the PR payload carried a milestone the separately fetched issue
  payload lacked. `ghMilestone` now takes the milestone to insert.
* `ghapi2db` `syncEvents`/`syncCommits`: one `*github.ListOptions` was shared by
  all goroutines (`opt.Page = response.NextPage` on a common pointer; the
  "deep copy" of `copt` was a pointer copy) — a repo whose first request ran
  after another goroutine advanced the shared page started at page N > 1 and
  silently missed its most recent events (a data race under `-race`). Now
  every goroutine owns its `ListOptions`.
* `ghapi2db` `syncLicenses`/`syncLangs`: a repository whose license / languages
  endpoint keeps answering 403 (GitHub's permanent "Repository access blocked"
  403s, not only abuse limits) was retried forever, hanging the hourly sync.
  The per-repo 403 retry is now bounded by `GHA2DB_MAX_GHAPI_RETRY`; then the
  repo is skipped with `Licenses abuse detected on o/r, giving up after N
  retries` (`Languages …`).
* `ghapi2db` stars restore (bug 50, Rust only, found by the first Rust `cii`
  sync on the test cluster): GitHub answers an empty stargazers page with
  `"startCursor": null` (and `"data": null` next to top-level errors); Go's
  `encoding/json` leaves such fields at their zero value, serde rejected them
  (`invalid type: null, expected a string`) so every repository of the stars
  restore was skipped. Every field of the GraphQL response is now
  null-tolerant like Go.
* Rust performance parity (item 52): every GitHub `Client` had its own small
  HTTP/1.1 connection pool and each GraphQL POST opened a new TLS connection,
  so the `ghapi2db` API phases ran 30–70 % slower than Go (whose clients all
  share `http.DefaultTransport`'s HTTP/2 connection). All clients and
  `raw_post` now share one process-wide pool (100 idle connections, 60 s
  idle age).
* Stale keep-alive connections (item 53, Rust only, follow-up of item 52 seen
  live as `GetRateLimit(21): Get "…/rate_limit": peer disconnected`): a pooled
  connection the server closed in the meantime made the next call fail
  immediately; Go's `http.Transport` replays such a request transparently
  (`shouldRetryRequest`: GET/HEAD/OPTIONS/TRACE always, a re-sendable body only
  when nothing was written yet). `github.rs` now does the same
  (`run_replaying`, two retries) and reports the exhausted case with Go's
  `EOF` wording instead of ureq's `peer disconnected`.
* `import_affs` (bug 51, both sides): `gha_actors.name` is stored as
  `maybeHide(TruncToBytes(name, 120))` but a re-import compared the raw name
  with it, so the 9 live actors with names longer than 120 bytes (and any
  hidden name) were counted as `updated actors` and rewritten with the same
  value on every daily import. The stored form is compared now.
* `gha2db` `eventExistsCollision`: the existing event's `created_at` (a
  `timestamp` column without a zone) was compared with the new event's time as
  an instant (`eD.Equal(createdAt)`), so re-running old-format hours (2012–2014,
  whose stamps carry `-07:00`/`-08:00` offsets and are stored as wall clocks)
  reported a bogus `event id collision: …` for every event. Both sides now
  compare the `YYYY-MM-DD HH:MM:SS` wall clocks (compat test
  `old_format_2014_rerun`).
* `api` `apiRepos`: the only handler without `defer c.Close()` after
  `getContextAndDB` — every `Repos` request leaked a connection pool for the
  server's lifetime. Rust drops the connection at scope end.
* `api` `ensureManualData`: the "approves/reviews mode only allowed for
  kubernetes project" error was assigned and immediately overwritten by the
  following `rows, err := …` (the `return` had been glued into the message
  string as `projectreturn`), so a non-`gha` project asking for `Approves` /
  `Reviews` with a manual range ran `calc_metric` on `hist_approvers.sql` /
  `hist_reviewers.sql` that do not exist for it. Both sides now return
  `ensureManualData: approves mode only allowed for kubernetes project (…)`.
* `api` cache-expiry log lines named the wrong TTL constant
  (`GithubIDContributions` printed the `CumulativeCounts` TTL 43200 although
  it expires after 86400; `SiteStats` printed the `CumulativeCounts` constant).
* `api` `apiSiteStats`: the four query goroutines sent on an unbuffered
  channel and the receiver returned on the first error, leaking the remaining
  goroutines and their connections on every failed request (buffered channel
  now; Rust uses an mpsc channel).
* `api` `SiteStats` request stampede (both sides, found 2026-11-20: cncf.io
  retried a `SiteStats(all)` request about every 2 s while the 12 h cache was
  expired, every retry started the 4 queries again and the PostgreSQL
  replicas ran out of memory): the cache and the calculation are per database
  now (all names of a project share them), at most one calculation per
  database runs (not tied to the request that started it), an expired value
  is returned at once while it is recalculated, requests without any value
  wait for the running calculation; the calculation waits for all 4 queries
  before it reports the first error. The cache lives 36 h
  (`GHA2DB_SITE_STATS_CACHE_TTL` sets another number of seconds).
* `api` cache expirations: `SiteStats` (was 12 h), `CumulativeCounts` (12 h)
  and `GithubIDContributions` (24 h) all keep their values for 36 h now
  (three separate constants).
* `api` `SiteStats` always returned `stargazers: 0`: it read the `Stargazers`
  name, the project stats metric writes `Stargazers/Watchers`.
* `api` `SiteStats` countries / companies queries: one scan of the actors /
  affiliations with index probes (`exists`) instead of 3 joins + `union`
  sorted for `count(distinct)` (All CNCF: countries 167 s -> 3 s, companies
  114 s -> 56 s on a warm cache, no sort memory); the same numbers.
* `GetRateLimits` (bug 54, both sides, found 2026-09-12 while explaining the
  multi-hour `kubeflow` syncs): the rate limits of **all** configured tokens
  were polled sequentially (one HTTPS `/rate_limit` round trip each) before
  **every** GitHub API call of `ghapi2db`/`sync_issues`. With the 49
  production tokens that is ~105 ms × 49 ≈ 5.25 s of pure overhead per API
  call (measured from a prod pod), so a repo with thousands of PR events took
  hours (kubeflow: 15 min syncs until 2026-09-09, 2.5–4.5 h afterwards under
  Go and Rust alike; the `API points: [...]` progress lines showed ~5000 unused
  points the whole time). Now polled concurrently and cached
  (`GHA2DB_GHAPI_RATE_LIMITS_CACHE`, see the `ghapi2db` notes above).

* Stale Go tests found by the parity audit (2026-09-13; the code was right,
  the tests were not): `series_test.go` `TestProcessAnnotations` filtered the
  `now`-dependent rows with `skipI` indices that were off by one since the
  `y100` quick range was added (2024-06-28) — 6/15 cases failed under Go;
  fixed (`{11}`→`{12}`, `{11, 13}`→`{12, 14}`) and mirrored in
  `tests/series_db.rs`. The sibling `devstats/metrics_test.go` did not compile
  since the Elasticsearch removal (5-arg `ProcessTag`) — fixed; with it
  compiling, 15 of its 70 `tests.yaml` cases fail identically under Go and
  Rust because the fixtures predate the current metric SQL (`gha_repo_groups`,
  `trepo_groups`/`tsig_mentions_labels` tag tables, changed `prs_state` /
  `reviews_per_user` sources) — kept as `KNOWN_STALE` in `tests/metrics_yaml.rs`
  by decision, not modernized. The Go tests Docker image never generated the
  `en_US.UTF-8` locale, so its `create database … lc_collate = 'en_US.UTF-8'`
  step could not succeed (`locale-gen` added to
  `devstats-docker-images/images/Dockerfile.tests`).
* Bug 60 (`ghapi2db` commits pass, Go and Rust alike, found 2026-09-14 by
  `devstats/devel/mega_health_check.sh` as "dangling" `gha_actors_emails` /
  `gha_actors_names` rows in the shared `affiliations` DB: 60/66 on prod,
  2819/3055 on test): `processCommit` recorded the author's and committer's
  email and name (origin 1) for **every** commit returned by the GitHub API,
  but inserted the actor row only for commits already present in
  `gha_commits` (`sha != ""` guard). Commits the GHA archives never delivered
  (pushes with more than 20 commits — the `linux` project on test — or
  events lost between hourly archives) therefore produced identity rows that
  referenced a missing actor, which nothing can join. The `sha` condition was
  removed from both actor inserts (author/committer) in Go and Rust, so an
  actor now exists for every identity row written; compat tests
  `commits_unknown_sha_ensures_actors[_in_shared_affiliations_db]`. The
  existing dangling rows were repaired in place (the GitHub user looked up by
  id and inserted exactly like `InsertActorTx` would have), not deleted.
* Bugs 61–68 (2026-09-14, all Go and Rust alike, found while implementing
  the GHA-gap items of `docs/ghapi2db-gha-gaps.md` — details in its §10):
  61 `get_repos` `restore_orphan_repo` attributed the restored commits of a
  renamed repository to its oldest alias (now the current name is derived
  from the data: the name of the newest native GHA event per repo id;
  existing rows repaired on prod and test); 62 the stars restore reported
  `restored 0 / checked 0` although GitHub returned nothing (404/empty) —
  silent data loss since 2026-07, now detected via `stargazerCount > 0` and
  logged as "unavailable"; 63 restore passes resolved `repo_id`/`org_id` from `gha_events`
  only, so a repository without events yet got `repo_id` 0 (now falls back to
  `gha_repos`); 64 the `issues prs` issue-attach step re-inserted the
  milestone of an event whose PR object had just written it (unique
  violation, insert-ignore now); 65 (two parts) one token was used per
  repository for a whole listing and the token choice trusted `GET
  /rate_limit`, which no longer reflects the real usage — the picker is now
  answer-driven per request (`ghClients.do`/`GhClients::call`: a token
  answering "rate limit exceeded" is marked exhausted until its reset and the
  request repeats with the next one at once; part 3: the legacy passes —
  commits listing, repository events, PR get, licenses, languages — go
  through the same picker instead of the one `/rate_limit`-hinted token they
  retried and then dropped the repository on); 66 `processCommit` identity
  rows for actor id 0 (see "Commits by SHA" above); 67 the gha2db
  `PullRequestEvent` writer inserted the milestone twice for a payload
  carrying both the issue and the pull request object (a pre-existing writer
  trap the archives never triggered — insert-ignore now, the two orphan
  synthetic events it left on prod `gha` were deleted so the PRs are
  re-synthesized); 68 the lib's artificial event rows (`ArtificialEvent`,
  `ArtificialPREvent`, `ghMilestone`) and `ghapi2db`'s `repoIDs()` resolved
  the repository id of a name with `max(repo_id)` over its events — for
  `kubernetes/kubernetes` that is the placeholder id 40511817 (one
  `CreateEvent` from 2015) rather than the real 20580498, and once an
  artificial event carried it the rule kept picking it (2M k/k artificial
  events under the placeholder on prod; the P1-C stub sweep found `0 pull
  requests with stub rows` for k/k). Now `CurrentRepoID`/`current_repo_id`
  picks, among the `gha_repos` ids of the name, the one with the newest
  native event under that name (the `GetTrackedRepos` rule; ids without
  native events after, ties → highest id, no `gha_repos` row → legacy
  `max(repo_id)`), cached per process, and the resolved id/org id are bound
  as parameters instead of the per-insert subselect (compat `repo_ids_*`,
  3 scenarios seeding one name under two ids; the misplaced prod rows were
  re-pointed to the live ids).
* Bug 69 (2026-09-15, Go and Rust alike, pre-existing — found by the morning
  health check after go-live in the `gha_logs` history: `Error: GetRateLimit
  call failed 6 times while getting PR, aborting` for grpc/grpc-dotnet,
  backstage, kubernetes-sigs/external-dns, kubestellar/console-marketplace
  …): in the legacy repository-events pass a `PullRequests.Get` answering
  404/410 (the PR was deleted on GitHub, e.g. `kubestellar/console-marketplace`
  #654) was retried like a transient error `MaxGHAPIRetry` (6) times and the
  repository's remaining events of the run were then given up, with a
  message blaming the rate limit and naming a bare repository config
  (`Number: 0, IssueID: 0`). Now a 404/410 is final: reported once (naming
  the PR: number, issue id, event), the PR is not synced (its issue events
  still are) and the run continues with the next event (compat
  `events_pr_fetch_errors`: `ev_pr_404` with a second event behind the deleted
  PR, new `ev_pr_410`, `ev_pr_502` unchanged — server errors are still
  retried and abort the repository).
* Bug 70 (2026-09-15, Go only; found by the get_repos compat suite after the
  log-noise polish below — `orphan_invalid_range` compared unequal once):
  the worker goroutines of `backfillPushEventCommits` and
  `restoreOrphanCommits` signalled their completion from a `defer`, so when a
  worker hit a fatal error (`FatalOnError` → panic, exit 2) the deferred send
  still let the main goroutine continue and racily print `Finished DB '…'`
  while the runtime was tearing the process down — the fatal run sometimes
  ended with a success-looking summary. Rust always exits at the fatal error
  (`process::exit(2)`, no summary), so the Go fix (signal only on the normal
  path; a panic ends the process anyway) makes both deterministic and equal.
  The compat suite had passed twice before because the race is timing
  dependent.
* Log-noise polish of the `get_repos` orphan restore (2026-09-15, Go and
  Rust alike, not a bug — the two biggest pre-existing "other error-ish"
  classes in the prod `gha_logs`, ≈30k lines a day): every `gha_repos` row
  without a clone (repositories deleted or moved on GitHub, excluded or never
  fetched: fluentd alone has 1,022 of them × 5 runs × 2 rows a day) printed
  `restoreOrphanRepo(DB=…, repo=…) error: …: repo not cloned: …`, and every
  clone of an **empty** GitHub repository (`istio/.github`,
  `youki-dev/.github`, `kube-logging/roadmap`,
  `prometheus-community/prometheus-community`, `cncf/multi-cloud-provisioner`,
  `istio-ecosystem/synergasia` — all `size=0`) printed `Warning: could not
  determine default ref for …: exit status 128, using HEAD` followed by
  `gitListCommits failed for …: exit status 1` on every run. Both are now
  counted per database — `Restoring orphan commits: DB '<db>': skipped N
  repo(s) without a clone` (decided in the work-list loop, before the
  workers) and `… skipped N empty clone(s)` (a clone whose `HEAD` is unborn,
  `git rev-parse --verify --quiet HEAD` fails, is skipped without the warning
  and without the error) — with one debug line per repository
  (`<db>/<repo>: repo not cloned: <path>, skipping`, `<db>/<repo>: empty
  clone (no commits), skipping`). A clone with commits but without
  `origin/HEAD` keeps the warning and is still scanned from `HEAD`; the
  `restoreOrphanRepo` stat check stays as a safety net. Compat:
  `orphan_not_cloned` (updated), new `orphan_not_cloned_no_debug`,
  `orphan_empty_clone` (`Repo::Empty` fixture: `git init` + `origin` remote,
  no commits), `orphan_empty_clone_with_others` (3 repos: not cloned, empty,
  normal — summary order and totals), `orphan_alias_only_clone` (updated).
  Second half (2026-09-15, after the 2nd megacheck of the day still showed
  the class on the *backfill* path — `backfillRepo(DB=opa, repo=…) error:
  opa: repo not cloned: …`, 2–3 lines per project per `FetchCommitsMode=1`
  run): `backfillPushEventCommits` / `backfill_push_event_commits` now
  filters the repositories without a clone before the workers, exactly like
  the orphan restore — one debug line per repository (`<db>/<repo>: repo not
  cloned: <path>, skipping`), one per-DB summary `FetchCommitsMode=<n>: DB
  '<db>': skipped N repo(s) without a clone`, and `Finished DB '<db>':
  backfilled … for N repos` counts the repositories actually backfilled
  (`backfillRepo`'s own stat check stays as a safety net; a plain file at the
  repository path is still processed and fails as before). Compat:
  `mode1_not_cloned` (updated), new `mode1_not_cloned_no_debug`,
  `projects_commits_both` (updated).
* Bug 71 (2026-09-15, Go and Rust alike; found by the 2nd megacheck of the
  day: prod `urunc` `PqError: code=42601, name=syntax_error` retried by
  `calc_metric` for 1h20m): the orphan restore attributed a push to the
  committer/author of its step commit and derived the event's
  `dup_actor_login` as "the actor's login, else its git name" — a commit with
  an **empty git identity** (`author  <> …` / `committer  <> …`, produced by
  ghp-import/MkDocs `gh-deploy` on `gh-pages` branches;
  `urunc-dev/urunc` `3457f224…`) therefore became a `PushEvent` with
  `dup_actor_login = ''` (and `gha_payloads`/`gha_commits` rows alike). The
  `users` tag (`users_tags.sql`: the top logins by event count over 3 months,
  1 event is enough in a small project) then contained `''`, and the
  `user_activity` metric (`multi_row_multi_column`, one column per user)
  generated `alter table "suser_activity" add column if not exists ""` —
  `zero-length delimited identifier`, a deterministic syntax error retried by
  DURABLE_PQ through the whole `GHA2DB_TRIALS` backoff (10s…1h, see bug 72)
  for each of the ~24 `user_activity*` invocations of the sync. Now the
  identity of the step commit falls back to the other one (empty committer →
  author, and — legacy shape — empty author → committer; `orphanPushActor` /
  `orphan_push_actor`) and a push whose head has **no usable identity at
  all** is not restored: `<db>/<repo>: push <sha>: no usable
  author/committer identity, skipping N commit(s)` (debug) and one per-DB
  summary `Restoring orphan commits: DB '<db>': skipped N commit(s) without
  an author/committer identity`; the commits are not claimed, so a second
  clone of the repository skips them too, and every run reports them again
  until they leave the orphan window. Per-commit `dup_author_login` may
  still be `''` — that is what gha2db writes (column default) for every
  native commit, only the event-level pusher login must never be empty.
  Prod repair: the `urunc` event `-2011734841005593738` (+ payload, commit,
  text rows) and the `''` row of `tusers` were deleted, the stuck
  `calc_metric` killed (the sync finished in 75 s after that, allow_fail
  WARNING); a scan of all 238 prod and all test DBs found no other
  orphan-restored empty login (`allprj` and `envoy` each carry one *native*
  GHA event with an empty login since years — not in `tusers`; every DB has
  two unreferenced `gha_actors` rows with `login = ''`, ids `0` and
  `-3750763034362895579`, pre-existing, left alone). Compat: new
  `orphan_empty_identity_skipped` (a raw `git hash-object -t commit` commit
  with ` <>` idents on top of commit 4: skipped in both runs, 4 restored, no
  `''` login anywhere), `orphan_empty_committer_uses_author` (→ `carol`,
  actor 3; commit row keeps the empty committer), and
  `orphan_empty_author_no_grouping` (legacy shape → committer `Dev`).
  Suggested (not applied — `../devstats` is out of scope):
  `metrics/shared/users_tags.sql` could also exclude `dup_actor_login = ''`
  defensively, since native GHA data contains such events too.
* Bug 72 (2026-09-15, Go and Rust alike, pre-existing — the DURABLE_PQ retry
  policy; raised by the user while looking at bug 71): `FatalOnError` retried
  **every** PostgreSQL error under `DURABLE_PQ` except four names
  (`program_limit_exceeded`, `undefined_column`, `invalid_catalog_name`,
  `character_not_in_repertoire`), so deterministic failures — a syntax error,
  a duplicate key in the data (`unique_violation`, the bug 64/67 history:
  `Key (id, event_id)=(…) already exists` retried for hours), a bad cast, a
  missing function — went through the whole `GHA2DB_TRIALS` backoff
  (10+30+60+120+300+600+1200+3600 s ≈ 1h39m, reconnecting each time) before
  failing with `too many attempts`, although retrying the very same statement
  can never succeed. Now `PqRetryable` / `pq_retryable` decides by SQLSTATE:
  retried are the conditions that can go away on their own — classes `08`
  (connection), `40` (transaction rollback: deadlocks, serialization), `53`
  (resources: too many connections, out of memory, disk full), `57`
  (operator intervention: shutdown, `cannot_connect_now`, `query_canceled`),
  `58` (system/IO errors), `72` (snapshot too old), plus `XX000`
  internal_error ("tuple concurrently updated"), `55000`/`55006`/`55P03`
  (object in use, lock not available), `25006`/`25P03` (read-only after a
  failover, idle-in-transaction timeout) and the concurrent-DDL races
  DevStats' many `create table/index if not exists` / `add column if not
  exists` processes can hit: `42P01` undefined_table, `42P07`
  duplicate_table, `42701` duplicate_column, `42710` duplicate_object and a
  `unique_violation` whose constraint is a system catalog index
  (`pg_type_typname_nsp_index`, `pg_class_relname_nsp_index`, … — `pg_`
  prefix). Everything else fails at once with the existing `<name> error is
  not retryable, even with DURABLE_PQ` line (the SQLSTATE itself when the
  name is unknown). The `too_many_connections` / `cannot_connect_now` /
  `driver: bad connection` / `cannot assign requested address` special cases
  (retried even without DURABLE_PQ) are unchanged. Unit tests: Go
  `TestPqRetryable` (`error_test.go`, added to the Makefile `test` target),
  Rust `pq_retryable_classification` (the same 59 code/constraint cases);
  compat: runq
  `durable_pq_retries_only_recoverable_errors` (syntax error and
  `runq_types_pkey` duplicate fail immediately with the not-retryable line;
  the same duplicate without DURABLE_PQ is a plain fatal; `undefined_table`
  goes through `GHA2DB_TRIALS=1,1` with two `retrying with DURABLE_PQ` /
  `Reconnected after 1 seconds` rounds and ends with `too many attempts,
  tried 2 times`), merge_dbs `column_mismatch_durable_pq_is_not_retried`
  unchanged. Prod's last 30 days of `PqError` lines were exactly the three
  classes this separates: `connection_failure` (DB restarts 09-08…09-12,
  still retried), `unique_violation` and `syntax_error` (now immediate).
* Bug 73 (2026-09-15, Go and Rust alike; found by the megacheck after the
  wip-37 all-branches restore went live): the orphan-commit restore
  **starved the PushEvent commit backfill** (`cmd/get_repos/fetch_commits.go`
  / `rust/cmd/get_repos/src/fetch_commits.rs`, and the `devstats` driver).
  Four coupled defects, the first two present since the Go original: (a) the
  mode-1 watermark `max(dup_created_at) from gha_commits where dup_repo_name`
  counted the restore's synthetic rows (negative `event_id`), whose dates are
  the landing dates of just-fetched commits, i.e. later than almost every
  loaded GHA push — so `created_at >= watermark` selected next to nothing
  (opentelemetry: 1 of 753 pushes of the day got commits); (b) synthetic
  pushes were themselves backfill candidates; (c) the restore ran first and
  unbounded, in the fetch-only get_repos step `devstats` runs before any
  project's `gha2db_sync`, so commits landed after the newest parsed GHA hour
  (PushEvent still in the next hour file) became "orphans" with synthetic
  pushes, and the real push then found no work. Fix: watermark and selection
  use real events only (`event_id > 0` / `e.id > 0`); the restore window is
  `[to − range, to]` with `to = least(max(gha_parsed.dt) + 1h | now(), start
  of the current hour)` per DB (`git log --until=@…`, tip = `rev-list -1
  --first-parent --before=@… <ref>`), printed as `Restoring orphan commits:
  DB '<db>': orphan commits since <from> until <to>`; `devstats` passes
  `GHA2DB_RESTORE_ORPHAN_COMMITS=""` to its fetch-only child (empty = off in
  both languages), so only the per-project sync step restores — after its
  backfill; and the backfill **takes over**: before inserting a real
  `(sha, event)` it deletes the synthetic `gha_commits` / `gha_commits_roles`
  rows of that sha (the real row becomes `is_distinct`), removes synthetic
  events left without commits (`gha_texts`, `gha_events_commits_files`,
  `gha_payloads`, `gha_events`) and runs the targeted `postprocess_*_ids.sql`
  for the partially emptied ones and the real pushes — lines `<repo>
  PushEvent <id>: took over commit <sha> from restored event <id>` (Debug)
  and `<repo>: took over N commit(s) from M restored push event(s) into K GHA
  push event(s), removed R emptied restored event(s)`. The fleet self-heals on
  the next mode-1 run (falco: pushes-with-commits 0/14 → 14/14 for the day).
  Compat: `orphan_then_backfill_takeover`, `orphan_takeover_texts`,
  `orphan_takeover_partial` (new `Step::SqlFrom` harness step for runtime
  SHAs), `orphan_quiet` expects the window line, the recent-merge fixtures
  use `yesterday()` (a today-dated commit is outside the hour-start horizon
  at 00:xx UTC); devstats compat env arrays gained
  `GHA2DB_RESTORE_ORPHAN_COMMITS=`. Left as is (data, not code): legacy
  synthetic events without commits and shas having both a real
  (`is_distinct = false`) and a synthetic row — the takeover only fires when a
  real row is inserted.
* `lib` `WriteToDB` / `ghawriter::write_to_db` + `ghapi2db` feed (2026-09-18):
  GitHub's event id sequence restarted on 2025-10-09 (and `PushEvent` /
  `CreateEvent` / `DeleteEvent` now use a second, parallel sequence), so new
  events reuse ids of 2016-2025 events and of each other; the writer's
  existence check saw a *different* stored event under the same id and
  dropped the new one (`event id collision`, ~0.05 % of the feed, more on
  dense DBs like `allprj`, 16 cross-family collisions in 5 prod days). Fix in
  both implementations: native ids born after a compiled-in epoch are stored
  as `raw id + band * 10^12` (`eventid.go` / `eventid.rs`, band 1 for the
  first family, band 2 for `Push`/`Create`/`Delete`; rules are a newest-first
  list, new GitHub sequences get a prepended rule with fresh bands). The
  `event id collision` line is left as it is, the megacheck `eventids`
  section reports post-epoch raw ids (a stale image still writing), band /
  type mismatches and banded-id collisions (a further GitHub change).
* SHA-256 git repositories (2026-12-11, Go and Rust alike; found by the
  megacheck: the syncs of `kubevela` and All CNCF failed from 2026-12-08 with
  `pq: value too long for type character varying(40)`): a repository with
  SHA-256 object ids has 64 character commit ids (the first one in the fleet:
  `kubevela/aws-auth-provider`). The 16 commit id columns (`gha_payloads`
  head / befor / commit, `gha_commits`, `gha_commits_roles`, `gha_pages`,
  `gha_branches`, `gha_commits_files`, `gha_events_commits_files`,
  `gha_skip_commits` sha, `gha_comments` commit_id / original_commit_id,
  `gha_pull_requests` base_sha / head_sha / merge_commit_sha, `gha_reviews`
  commit_id) were `varchar(40)`, and `get_repos` took only 40 hex characters
  for a commit id, so it skipped such a repository (`cannot resolve
  refs/remotes/origin/main`). Fix in both implementations: `structure`
  creates the columns as `varchar(64)`; `gha2db` and `ghapi2db` widen them
  when they start on a database created before (`WidenCommitIDColumns` in
  `pg_conn.go`, `widen_commit_id_columns` in `pg/api.rs`): one catalog query
  when there is nothing to do, otherwise one short transaction per table
  (`lock_timeout` 15 s; only the catalog changes, no table or index is
  rewritten) and the line `Widened commit id column(s) of '<table>' table to
  varchar(64): <columns>`. A table that cannot be changed gives `Warning:
  cannot widen commit id column(s) of '<table>' table to varchar(64)
  (<columns>): <reason>`, the tool goes on and the next run tries again
  (`devstats/util_sql/modify_data_14.sql` does the same by hand). `get_repos`
  takes 40 or 64 hex characters. Tests: Go `TestWidenCommitIDColumns`
  (`pg_test.go`) and `TestValidSHA`; Rust `widen_commit_id_columns`
  (`tests/pg_db.rs`) and `valid_sha_of_both_lengths`; compat: three
  `sha256_*` / `commit_id_columns_*` cases in `gha2db`, two in `ghapi2db`,
  four `sha256_repository_*` in `get_repos` (a real `git init
  --object-format=sha256` repository), one in `reconcile_dbs`, and the
  column widths in `structure`.
* Half-written events (2026-12-11, Go and Rust alike; found while repairing
  the failure above: 120 events of `kubevela` and 15 of `allprj` had their
  `gha_events` and `gha_payloads` rows and nothing else). The event writer
  (`WriteToDB` / `WriteToDBOldFmt` in `ghawriter.go`, `write_to_db` /
  `write_to_db_old_fmt` in `ghawriter/writer.rs`) stored the event row and
  the payload row one by one, without a transaction, and opened a
  transaction only for the other rows of the event. A fatal error in those
  rows left the first two; every later run found the event row, skipped the
  event, and its other rows were never written. Fix in both implementations:
  one transaction per event, from the event row to the last row. An event is
  stored in full or not at all, and the run after a failure stores it. The
  repository and organization rows (shared by all events, `insert ... on
  conflict do nothing`) are written before the transaction and outside it,
  so a writer never holds an open transaction while it asks the pool for a
  second connection. What else changes:
  * A connection lost during the event or payload insert is fatal, as it
    always was for every other row of the event (before, these two
    statements reconnected and tried again). Nothing of the event is
    stored and the next run stores it.
  * Go: an error of `Begin` or `Commit` is always fatal (`beginEvent`,
    `commitEvent`). Before, for the errors `FatalOnError` answers with
    "retry" or "reconnect", the writer went on with no transaction, or
    counted an event whose commit failed as written. Rust was always fatal
    there.
  * Pre-2015 format: an event without a payload is still stored as its
    event row alone (in its own transaction), result 0. One value can
    differ after a failure: the event row gets the id its organization has
    in `gha_orgs`, and none when the event is the first one of the
    organization. When such a first event fails, its organization row is
    already stored, so the next run stores the event with the organization
    id.

  Tests: Go `TestWriteToDBOneTransaction` (`pg_test.go`: another session
  sees no row of an event while its writer waits at a later row; a failing
  comment row, payload row and pre-2015 forkee row leave nothing, no open
  transaction, and the same event is stored in full once the cause is
  repaired); Rust `write_to_db_one_transaction` (`tests/pg_db.rs`: the same
  without the failing writes, a fatal error ends the Rust process); compat
  `event_transaction_failed_event_leaves_nothing` and
  `event_transaction_old_format_failed_event_leaves_nothing` in `gha2db`
  (a run dies in the middle of an hour: the events before are complete,
  nothing of the failing one is stored; after the repair the next run
  leaves the database of a run that never failed). All four fail with the
  writers from before the change.
* Feed pages GitHub cannot build (2026-12-14, Go and Rust alike; found by
  the megacheck: 29 `ghapi2db` runs on prod and 12 on test "gave up GitHub
  API calls after all retries" in three days). From 2026-12-11 GitHub
  answers `502` after 10 seconds for a page of 100 events of a repository
  events feed that is full of release events with many assets (60 kB to
  150 kB an event: `podman-desktop/testing-prereleases`,
  `flatcar/sysext-bakery`, `open-telemetry/opentelemetry-collector-releases`,
  `godotengine/godot-builds`, ...), on every try. The pass tried six times,
  gave the feed up and the run ended with status 3, on every run. Fix in
  both implementations (`cmd/ghapi2db/feed.go`, `rust/cmd/ghapi2db/src/feed.rs`):
  a feed page answered with `502` or `504` is not tried again; the same
  events are asked for 10 per page, and 1 per page when that fails the same
  way (`feedPageSizes`: every size divides the one before, so the position in
  the feed maps to a page start: the events from the 101st on are page 11 of
  10 events; the feed is its newest 300 events at any page size, GitHub
  answers 422 beyond them). The smaller size is kept for the rest of that
  repository's feed in the run. The line `<pass>: <org/repo> events page N:
  status 502, asking for 10 events per page` tells it; the pages of a
  smaller size are named `events page N (10 per page)`. Every other error
  (500, 503, 401, no answer), and a `502` / `504` at 1 event per page, is
  handled as before: tried again, then given up, named in the last line,
  status 3. `apiPageStop` / `api_page_stop` is `apiPage` with a function
  that is asked about every 5xx or 401 answer before it is handled.
  Tests: Go `TestAPIPageStop`, `TestFeedPageSizes`
  (`cmd/ghapi2db/retry_test.go`); Rust
  `api_page_stop_asks_about_server_errors`, `feed_page_sizes`; compat: five
  `repo_events_*` cases in `ghapi2db` (10 per page; 1 per page with an empty
  page; from the middle of a feed up to the 300th event; given up when 1 per
  page fails too; 503 and 500 keep the page size).
* Megabyte rows in the logs table (2026-12-14, Go and Rust alike; found
  with the item above). A tool logs the whole standard output of a command
  that failed as one message (`exec.go`), and `ghapi2db` logs some lists as
  one message: the prod `gha_logs` held 19 messages of 1 to 9.3 MB and 314
  of 100 kB to 1 MB. Such a row matches almost any `like '%...%'` search of
  the logs, and psql's table format pads every line of it to its longest
  line (29 GB of output for the 9.3 MB row). Fix in both implementations
  (`CapLogMsg` in `log.go`, `cap_log_msg` in `log.rs`): a message of more
  than 512 KiB (`LogMsgLimit`, 524,288 bytes) is written to `gha_logs` as
  its first 256 KiB, the line `(... N bytes removed ...)` and its last 256
  KiB; both cuts are moved to UTF-8 character boundaries (N is what was
  really removed). Messages up to the limit are stored as before, and
  standard output always gets the full text. Tests: Go `TestCapLogMsg`
  (`log_test.go`); Rust `cap_log_msg_cases`; compat
  `failed_command_output_over_the_log_limit_is_capped_in_the_logs_table` in
  `gha2db_sync` (a child that prints 1.2 MB and ends with status 3: the rows
  Go and Rust store are equal to the expected text, both cuts inside a
  3 byte character).

### Rust-only bugs found after go-live (Go was correct)

* Bug 55 (`goregex`, Rust only, found 2026-09-13 04:44 UTC by the overnight
  log check, one day after the switch to the `-rust` images): a `-` that
  follows a class escape, a POSIX class or a completed range inside a bracket
  expression is a **literal** in Go (`[\w-+\d.]` = word chars, `-`, `+`,
  digits, `.`), but the adapter expanded `\w` to `0-9A-Za-z_` and left the `-`
  alone, producing the range `_-+` which the `regex` crate rejects
  (`invalid character class range, the start must be <= the end`). The only
  real pattern with this construct is containerd's
  `annotation_regexp: '^v?\d+\.\d+\.\d+(-[\w-+\d.]+)?$'`, so the 2026-09-13
  00:18 UTC containerd sync failed at `annotations` (exit 2, sync aborted
  before metrics; the Job itself is `Complete` because `devstats` logs the
  error and exits 0) — the first Rust run that reached the once-a-day
  annotations step. Fixed in `goregex::emit_class` (a `-` after such an item
  is emitted as `\-`; `\pL`/`\PN` one-letter classes are consumed as one item),
  covered by unit tests mirroring `regexp.MatchString` results from Go for
  `[\w-+\d.]`, `[a-c-e]`, `[\d-x]`, `[[:alpha:]-x]`, `[\pL-x]`, `[\w--]`,
  `[\w-\-]`, `[a\-z]`, `[a-c-]`, `[--x]`, `[\.-z]`, `[^\w-+]`, plus a test that
  compiles every `annotation_regexp` of the sibling `devstats/projects.yaml`
  when it is available.
* Bug 59 (`threads::num_cpu`, Rust only, found 2026-09-13 by comparing
  per-step durations in prod `gha_logs` after the switchover): Go's
  `runtime.NumCPU()` is the popcount of the process' `sched_getaffinity` mask
  and ignores cgroup CPU quotas, but the port used
  `std::thread::available_parallelism()`, which also caps the count to the
  cgroup v2 `cpu.max` bandwidth limit. Every DevStats CronJob sets
  `GHA2DB_NCPUS=8` with a pod CPU limit of 6 or 10, so `GetThreadsNum`
  returned 8 under Go but the `NCPUs > NumCPU` clamp gave **6** under Rust on
  the limit-6 pods (`Running (6 CPUs)` vs `Running (8 CPUs)` banners). The
  visible symptom was `gha2db` taking ~28 s instead of ~21 s per hourly sync:
  a 6-hour window plus the current hour is 7 archives, Go fetched all 7 in
  parallel, Rust only 6, so the current hour (which always ends in the
  `No data yet` retry cycle with `sleep((1+intn(3))*trials)`) started ~6 s
  later. `num_cpu()` now uses `libc::sched_getaffinity` + `CPU_COUNT` on
  Linux/Android and falls back to `available_parallelism()` elsewhere; unit
  tests check `num_cpu() >= available_parallelism()` and that it equals the
  popcount of `Cpus_allowed_list` from `/proc/self/status` (both verified
  inside `docker run --cpus=6`, where the affinity count is the host's 16 and
  the std answer is 6).
