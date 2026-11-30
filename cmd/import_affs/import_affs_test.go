package main

import (
	"database/sql"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	lib "github.com/cncf/devstatscode"
	"github.com/lib/pq"
)

func TestInsertRowsSQL(t *testing.T) {
	var testCases = []struct {
		into         string
		nCols, nRows int
		expected     string
	}{
		{"gha_companies(name)", 1, 1, "insert into gha_companies(name) values($1) on conflict do nothing"},
		{
			"gha_actors_emails(actor_id, email)", 2, 3,
			"insert into gha_actors_emails(actor_id, email) values($1, $2), ($3, $4), ($5, $6) on conflict do nothing",
		},
	}
	for index, test := range testCases {
		got := insertRowsSQL(test.into, test.nCols, test.nRows)
		if got != test.expected {
			t.Errorf("test number %d, expected %q, got %q", index+1, test.expected, got)
		}
	}
}

func day(year int) time.Time {
	return time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
}

func aff(id int, company, original string, to int, source string) affRow {
	return affRow{id, company, original, day(1900), day(to), source}
}

// Bytes order strings, then the dates, then the source: the same order as Rust AtomicRows::sort
func TestAtomicRowsSort(t *testing.T) {
	rows := atomicRows{
		emails:    []actorValue{{2, "b"}, {1, "z"}, {1, "a"}, {-5, "é"}, {1, "Z"}},
		names:     []actorValue{{7, "b"}, {7, "a"}},
		companies: []string{"b", "B", "a"},
		affs: []affRow{
			aff(1, "Acme", "Acme Inc", 2100, "user"),
			aff(1, "Acme", "ACME", 2100, "manual"),
			aff(1, "Acme", "ACME", 2020, "user"),
			aff(1, "Acme", "ACME", 2100, "config"),
			aff(0, "Zeta", "Zeta", 2100, ""),
		},
	}
	rows.sort()
	expected := atomicRows{
		emails:    []actorValue{{-5, "é"}, {1, "Z"}, {1, "a"}, {1, "z"}, {2, "b"}},
		names:     []actorValue{{7, "a"}, {7, "b"}},
		companies: []string{"B", "a", "b"},
		affs: []affRow{
			aff(0, "Zeta", "Zeta", 2100, ""),
			aff(1, "Acme", "ACME", 2020, "user"),
			aff(1, "Acme", "ACME", 2100, "config"),
			aff(1, "Acme", "ACME", 2100, "manual"),
			aff(1, "Acme", "Acme Inc", 2100, "user"),
		},
	}
	if !reflect.DeepEqual(rows, expected) {
		t.Errorf("expected:\n%+v\ngot:\n%+v", expected, rows)
	}
}

func fixtureSQL(t *testing.T, rel string) string {
	data, err := ioutil.ReadFile("../../rust/compat/fixtures/" + rel)
	if err != nil {
		t.Fatalf("cannot read fixture %s: %v", rel, err)
	}
	return string(data)
}

func table(t *testing.T, con *sql.DB, query string) [][]string {
	rows, err := con.Query(query)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	res := [][]string{}
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		dest := make([]interface{}, len(cols))
		for i := range vals {
			dest[i] = &vals[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatalf("scan %q: %v", query, err)
		}
		row := make([]string, len(cols))
		for i, val := range vals {
			row[i] = val.String
		}
		res = append(res, row)
	}
	return res
}

// previousImport - one actor with an imported email and name, one email and one name kept by origin = 1
// Needs the test PostgreSQL server: PG_DB=dbtest (and PG_PASS), like 'make dbtest'
func previousImport(t *testing.T, name string) (*lib.Ctx, *sql.DB, func()) {
	if os.Getenv("PG_DB") != "dbtest" {
		t.Skip("database test: set PG_DB=dbtest")
	}
	var ctx lib.Ctx
	ctx.Init()
	ctx.TestMode = true
	ctx.PgDB = "dbtest_" + name
	lib.DropDatabaseIfExists(&ctx)
	if !lib.CreateDatabaseIfNeeded(&ctx) {
		t.Fatalf("failed to create database %q", ctx.PgDB)
	}
	con := lib.PgConn(&ctx)
	cleanup := func() {
		_ = con.Close()
		lib.DropDatabaseIfExists(&ctx)
	}
	lib.ExecSQLWithErr(con, &ctx, fixtureSQL(t, "import_affs/schema.sql"))
	lib.ExecSQLWithErr(
		con,
		&ctx,
		"insert into gha_actors_emails(actor_id, email, origin) values (1, 'old@x', 0), (1, 'kept@x', 1); "+
			"insert into gha_actors_names(actor_id, name, origin) values (1, 'Old', 0), (1, 'Kept', 1); "+
			"insert into gha_companies(name) values ('Old Co'); "+
			"insert into gha_actors_affiliations(actor_id, company_name, original_company_name, dt_from, dt_to, source) "+
			"values (1, 'Old Co', 'Old Co', '1900-01-01', '2100-01-01', 'user')",
	)
	return &ctx, con, cleanup
}

func newImport() *atomicRows {
	rows := &atomicRows{
		emails: []actorValue{{1, "new@x"}, {1, "kept@x"}},
		names:  []actorValue{{1, "New"}},
		// the same primary key twice: the smaller row is the one stored
		affs: []affRow{
			aff(1, "Co 0001", "Zeta", 2100, "user"),
			aff(1, "Co 0001", "Alpha", 2100, "manual"),
			aff(1, "Co 0002", "Co 0002", 2020, "user"),
		},
	}
	// more than two insert statements
	for i := 0; i < 2500; i++ {
		rows.companies = append(rows.companies, fmt.Sprintf("Co %04d", i))
	}
	return rows
}

var previous = []string{
	"select actor_id, email, origin from gha_actors_emails order by 2",
	"select actor_id, name, origin from gha_actors_names order by 2",
	"select name from gha_companies order by 1",
	"select company_name, original_company_name, source from gha_actors_affiliations order by 1",
	"select sha from gha_imported_shas order by 1",
}

func assertNewImport(t *testing.T, con *sql.DB) {
	var testCases = []struct {
		query    string
		expected [][]string
	}{
		{previous[0], [][]string{{"1", "kept@x", "1"}, {"1", "new@x", "0"}}},
		{previous[1], [][]string{{"1", "Kept", "1"}, {"1", "New", "0"}}},
		{"select count(*), min(name), max(name) from gha_companies", [][]string{{"2500", "Co 0000", "Co 2499"}}},
		{previous[3], [][]string{{"Co 0001", "Alpha", "manual"}, {"Co 0002", "Co 0002", "user"}}},
		{previous[4], [][]string{{"sha1"}, {"sha2"}}},
	}
	for index, test := range testCases {
		got := table(t, con, test.query)
		if !reflect.DeepEqual(got, test.expected) {
			t.Errorf("test number %d (%s), expected %+v, got %+v", index+1, test.query, test.expected, got)
		}
	}
}

func TestWriteAtomicReplacesPreviousImport(t *testing.T) {
	ctx, con, cleanup := previousImport(t, "import_affs_gounit_replace")
	defer cleanup()
	writeAtomic(con, ctx, fixtureSQL(t, "import_affs/clean_affiliations.sql"), newImport(), []string{"sha1", "sha2"})
	assertNewImport(t, con)
}

func TestWriteAtomicTxRollsBack(t *testing.T) {
	ctx, con, cleanup := previousImport(t, "import_affs_gounit_rollback")
	defer cleanup()
	lib.ExecSQLWithErr(con, ctx, "alter table gha_companies add constraint no_last check (name <> 'Co 2499')")
	before := [][][]string{}
	for _, query := range previous {
		before = append(before, table(t, con, query))
	}
	rows := newImport()
	rows.sort()
	err := writeAtomicTx(con, ctx, fixtureSQL(t, "import_affs/clean_affiliations.sql"), rows, []string{"sha1"})
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) || pqErr.Code != "23514" {
		t.Fatalf("expected a check violation, got %v", err)
	}
	after := [][][]string{}
	for _, query := range previous {
		after = append(after, table(t, con, query))
	}
	if !reflect.DeepEqual(after, before) {
		t.Errorf("expected the previous import:\n%+v\ngot:\n%+v", before, after)
	}
}

func TestWriteAtomicRepeatsTransactionAfterDeadlock(t *testing.T) {
	ctx, con, cleanup := previousImport(t, "import_affs_gounit_retry")
	defer cleanup()
	lib.ExecSQLWithErr(con, ctx, "create sequence fail_seq")
	lib.ExecSQLWithErr(
		con,
		ctx,
		"create function fail_first() returns trigger language plpgsql as $$ begin "+
			"if nextval('fail_seq') = 1 then raise exception 'simulated deadlock' using errcode = '40P01'; end if; "+
			"return null; end $$",
	)
	lib.ExecSQLWithErr(
		con, ctx, "create trigger fail_first before insert on gha_actors_emails for each statement execute function fail_first()",
	)
	ctx.Trials = []int{0}
	writeAtomic(con, ctx, fixtureSQL(t, "import_affs/clean_affiliations.sql"), newImport(), []string{"sha1", "sha2"})
	got := table(t, con, "select last_value from fail_seq")
	if !reflect.DeepEqual(got, [][]string{{"2"}}) {
		t.Errorf("expected two attempts, got %+v", got)
	}
	assertNewImport(t, con)
}

func strPtr(s string) *string {
	return &s
}

func intPtr(i int) *int {
	return &i
}

func floatPtr(f float64) *float64 {
	return &f
}

// The same vectors as Rust changed_actor_fields_like_go
func TestChangedActorFields(t *testing.T) {
	full := csData{
		CountryID: strPtr("pl"), Sex: strPtr("f"), Tz: strPtr("Europe/Warsaw"), SexProb: floatPtr(0.9), TzOffset: intPtr(60), Age: intPtr(30),
	}
	var testCases = []struct {
		name     bool
		db, json csData
		expected string
	}{
		{true, csData{}, csData{}, "name"},
		{false, full, full, ""},
		{false, csData{}, full, "country_id, sex, sex_prob, tz, tz_offset, age"},
		{true, full, csData{}, "name, country_id, sex, sex_prob, tz, tz_offset, age"},
		// NULL is not the empty string
		{false, csData{CountryID: strPtr("")}, csData{}, "country_id"},
		// floats are compared with a tolerance
		{false, csData{SexProb: floatPtr(0.9)}, csData{SexProb: floatPtr(0.9 + 1e-12)}, ""},
		{false, csData{SexProb: floatPtr(0.9)}, csData{SexProb: floatPtr(0.8)}, "sex_prob"},
		{true, csData{Tz: strPtr("UTC"), TzOffset: intPtr(0)}, csData{Tz: strPtr("UTC"), TzOffset: intPtr(60)}, "name, tz_offset"},
	}
	for index, test := range testCases {
		got := changedActorFields(test.name, &test.db, &test.json)
		if got != test.expected {
			t.Errorf("test number %d, expected %q, got %q", index+1, test.expected, got)
		}
	}
}

// The same vectors as Rust listed_like_go
func TestListed(t *testing.T) {
	got := listed("Added actor", "Added actors", []string{"b", "a", "B", "é"})
	expected := []string{"Added actor: B", "Added actor: a", "Added actor: b", "Added actor: é"}
	if !reflect.DeepEqual(got, expected) {
		t.Errorf("expected %+v, got %+v", expected, got)
	}
	if got := listed("Added actor", "Added actors", nil); len(got) != 0 {
		t.Errorf("expected no lines, got %+v", got)
	}
	items := []string{}
	for i := maxListed + 2; i >= 0; i-- {
		items = append(items, fmt.Sprintf("item %03d", i))
	}
	got = listed("Added company", "Added companies", append([]string{}, items...))
	if len(got) != maxListed+1 || got[0] != "Added company: item 000" || got[maxListed-1] != fmt.Sprintf("Added company: item %03d", maxListed-1) ||
		got[maxListed] != "Added companies not listed: 3" {
		t.Errorf("expected %d sorted lines and 3 not listed, got %+v", maxListed, got)
	}
	// exactly maxListed items: all of them, nothing else
	got = listed("Added company", "Added companies", items[3:])
	if len(got) != maxListed || got[maxListed-1] != fmt.Sprintf("Added company: item %03d", maxListed-1) {
		t.Errorf("expected %d lines, got %+v", maxListed, got)
	}
}

// The same vectors as Rust affs_changes_like_go
func TestAffsChanges(t *testing.T) {
	before := &affsState{
		companies: stringSet{"A": {}, "B": {}},
		actors:    map[int][2]string{1: {"d1", "A"}, 2: {"d2", "B"}, -7: {"d3", "A"}},
	}
	after := &affsState{
		companies: stringSet{"B": {}, "D": {}, "C": {}},
		actors:    map[int][2]string{2: {"d2", "B"}, -7: {"d4", "C"}, 3: {"d5", "D"}},
	}
	added, removed, ids := affsChanges(before, after)
	sort.Strings(added)
	if !reflect.DeepEqual(added, []string{"C", "D"}) || !reflect.DeepEqual(removed, []string{"A"}) || !reflect.DeepEqual(ids, []int{-7, 1, 3}) {
		t.Errorf("expected [C D], [A], [-7 1 3], got %+v, %+v, %+v", added, removed, ids)
	}
	added, removed, ids = affsChanges(before, before)
	if len(added) != 0 || len(removed) != 0 || len(ids) != 0 {
		t.Errorf("expected no changes, got %+v, %+v, %+v", added, removed, ids)
	}
}

// The same scenario as Rust changes_lines_after_write_atomic
func TestChangesLinesAfterWriteAtomic(t *testing.T) {
	ctx, con, cleanup := previousImport(t, "import_affs_gounit_changes")
	defer cleanup()
	lib.ExecSQLWithErr(
		con,
		ctx,
		"insert into gha_actors(id, login) values (1, 'zed'), (1, 'alice'), (2, 'bob'); "+
			"insert into gha_actors_affiliations(actor_id, company_name, original_company_name, dt_from, dt_to, source) "+
			"values (2, 'Old Co', 'Old Co', '1900-01-01', '2100-01-01', 'user')",
	)
	before := readAffsState(con, ctx)
	if before == nil {
		t.Fatalf("expected the state before the import")
	}
	if before.emails != 2 || before.names != 2 || before.affs != 2 || !reflect.DeepEqual(before.companies, stringSet{"Old Co": {}}) {
		t.Errorf("unexpected state before the import: %+v", before)
	}
	// the same rows give the same digest
	if len(before.actors) != 2 || len(before.actors[1][0]) != 32 || before.actors[1] != before.actors[2] || before.actors[1][1] != "Old Co [user]" {
		t.Errorf("unexpected actors before the import: %+v", before.actors)
	}
	if lines := changesLines(con, ctx, before, before); !reflect.DeepEqual(lines, []string{
		"Changes: emails: 2 -> 2, names: 2 -> 2, companies: 1 -> 1, affiliations: 2 -> 2",
		"Changes: added companies: 0, removed companies: 0, actors with changed affiliations: 0",
	}) {
		t.Errorf("expected no changes, got %+v", lines)
	}
	writeAtomic(con, ctx, fixtureSQL(t, "import_affs/clean_affiliations.sql"), newImport(), []string{"sha1", "sha2"})
	after := readAffsState(con, ctx)
	if after == nil {
		t.Fatalf("expected the state after the import")
	}
	expected := []string{
		"Changes: emails: 2 -> 2, names: 2 -> 2, companies: 1 -> 2500, affiliations: 2 -> 2",
		"Changes: added companies: 2500, removed companies: 1, actors with changed affiliations: 2",
	}
	for i := 0; i < maxListed; i++ {
		expected = append(expected, fmt.Sprintf("Added company: Co %04d", i))
	}
	expected = append(
		expected,
		fmt.Sprintf("Added companies not listed: %d", 2500-maxListed),
		"Removed company: Old Co",
	)
	// the login lookup failed: the lines before it are still there
	lib.ExecSQLWithErr(con, ctx, "alter table gha_actors rename to gha_actors_gone")
	if lines := changesLines(con, ctx, before, after); !reflect.DeepEqual(lines, expected) {
		t.Errorf("expected:\n%+v\ngot:\n%+v", expected, lines)
	}
	lib.ExecSQLWithErr(con, ctx, "alter table gha_actors_gone rename to gha_actors")
	// an actor with several logins is listed with the smallest one
	expected = append(
		expected,
		"Changed affiliations: alice (1): 'Old Co [user]' -> 'Co 0002 < 2020-01-01, Co 0001 [manual,user]'",
		"Changed affiliations: bob (2): 'Old Co [user]' -> ''",
	)
	if lines := changesLines(con, ctx, before, after); !reflect.DeepEqual(lines, expected) {
		t.Errorf("expected:\n%+v\ngot:\n%+v", expected, lines)
	}
}

// A failed query of the report is not fatal: no state, nothing reported
func TestReadAffsStateFailureIsNotFatal(t *testing.T) {
	ctx, con, cleanup := previousImport(t, "import_affs_gounit_nostate")
	defer cleanup()
	for _, sql := range []string{
		"alter table gha_actors_affiliations rename column source to src",
		"alter table gha_companies rename to gha_companies_gone",
		"alter table gha_actors_names rename to gha_actors_names_gone",
	} {
		lib.ExecSQLWithErr(con, ctx, sql)
		if state := readAffsState(con, ctx); state != nil {
			t.Errorf("after %q: expected no state, got %+v", sql, state)
		}
	}
	reportChanges(con, ctx, nil)
}

// Whatever happens in a part of the report, the caller goes on: the same cases as Rust best_effort_like_go
func TestBestEffort(t *testing.T) {
	done := 0
	bestEffort(func() { done++ })
	bestEffort(func() { panic("boom") })
	bestEffort(func() {
		var missing map[string]int
		missing["x"] = 1
	})
	bestEffort(func() {
		items := []string{}
		done += len(items[3])
	})
	// a part inside a part: the outer one is still guarded after the inner one
	bestEffort(func() {
		bestEffort(func() { done += 10 })
		items := []int{}
		done += items[1]
	})
	bestEffort(func() { done++ })
	if done != 12 {
		t.Errorf("expected 3 parts to run to their end, got %d", done)
	}
}

func setting(t *testing.T, con *sql.DB, name string) string {
	got := table(t, con, "show "+name)
	return got[0][0]
}

// The report does not wait for a locked table: it gives up after its lock timeout, which stays in its
// own transaction. The same scenario as Rust read_affs_state_gives_up_on_lock
func TestReadAffsStateGivesUpOnLock(t *testing.T) {
	ctx, con, cleanup := previousImport(t, "import_affs_gounit_lock")
	defer cleanup()
	con.SetMaxOpenConns(2)
	blocker, err := con.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err = blocker.Exec("lock table gha_companies in access exclusive mode"); err != nil {
		t.Fatalf("lock: %v", err)
	}
	started := time.Now()
	state := readAffsState(con, ctx)
	waited := time.Since(started)
	if state != nil {
		t.Errorf("expected no state while gha_companies is locked, got %+v", state)
	}
	if waited < 9*time.Second || waited > 40*time.Second {
		t.Errorf("expected to give up after the 10 s lock timeout, waited %v", waited)
	}
	if err = blocker.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	// both timeouts are set for the queries of the report
	lock, statement := "", ""
	err = reportTx(con, ctx, func(tx *sql.Tx) error {
		return queryRows(
			tx, ctx, "select current_setting('lock_timeout'), current_setting('statement_timeout')", nil,
			func(rows *sql.Rows) error {
				return rows.Scan(&lock, &statement)
			},
		)
	})
	if err != nil || lock != "10s" || statement != "1min" {
		t.Errorf("expected lock_timeout 10s and statement_timeout 1min in the report, got %q, %q, error %v", lock, statement, err)
	}
	// both connections of the pool: the timeouts of the report are gone with its transaction
	con.SetMaxOpenConns(1)
	for i := 0; i < 2; i++ {
		if lock, statement := setting(t, con, "lock_timeout"), setting(t, con, "statement_timeout"); lock != "0" || statement != "0" {
			t.Errorf("expected no timeouts outside the report, got lock_timeout %q, statement_timeout %q", lock, statement)
		}
	}
	state = readAffsState(con, ctx)
	if state == nil || state.emails != 2 || len(state.companies) != 1 {
		t.Errorf("expected the state after the lock is gone, got %+v", state)
	}
}
