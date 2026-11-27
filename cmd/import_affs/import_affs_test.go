package main

import (
	"database/sql"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"reflect"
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
