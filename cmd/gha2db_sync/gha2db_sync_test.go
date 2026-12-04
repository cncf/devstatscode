package main

import (
	"math"
	"os"
	"reflect"
	"testing"
	"time"

	lib "github.com/cncf/devstatscode"
)

// The hours whose number of events or commits differs between two counts, and the oldest of them
func TestLateDataOldest(t *testing.T) {
	h := func(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, time.UTC) }
	type counts = map[time.Time][2]int
	var testCases = []struct {
		name   string
		before counts
		after  counts
		oldest time.Time
		hours  int
	}{
		{"nothing counted", counts{}, counts{}, time.Time{}, 0},
		{
			"nothing changed",
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			time.Time{}, 0,
		},
		{
			"one hour got events",
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			counts{h(3, 5): {10, 2}, h(3, 6): {5, 0}},
			h(3, 6), 1,
		},
		{
			"one hour got commits only",
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			counts{h(3, 5): {10, 3}, h(3, 6): {4, 0}},
			h(3, 5), 1,
		},
		{
			"an hour that had nothing before",
			counts{h(3, 6): {4, 0}},
			counts{h(2, 23): {1, 0}, h(3, 6): {4, 0}},
			h(2, 23), 1,
		},
		{
			"several hours: the oldest one is returned",
			counts{h(2, 20): {7, 1}, h(3, 5): {10, 2}, h(3, 6): {4, 0}, h(3, 7): {1, 1}},
			counts{h(2, 20): {7, 1}, h(2, 22): {0, 3}, h(3, 5): {12, 2}, h(3, 6): {4, 0}, h(3, 7): {2, 4}},
			h(2, 22), 3,
		},
		{
			"an hour that lost its rows changed too",
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			counts{h(3, 6): {4, 0}},
			h(3, 5), 1,
		},
		{
			"fewer rows than before",
			counts{h(3, 5): {10, 2}},
			counts{h(3, 5): {9, 2}},
			h(3, 5), 1,
		},
		{
			"an hour counted as empty is no change",
			counts{h(3, 6): {4, 0}},
			counts{h(3, 5): {0, 0}, h(3, 6): {4, 0}},
			time.Time{}, 0,
		},
	}
	for index, test := range testCases {
		oldest, hours := lateDataOldest(test.before, test.after)
		if !oldest.Equal(test.oldest) || oldest.IsZero() != test.oldest.IsZero() || hours != test.hours {
			t.Errorf("test number %d (%s): expected %v, %d, got %v, %d", index+1, test.name, test.oldest, test.hours, oldest, hours)
		}
	}
}

// What the time series of every hour were calculated from: the hourly events series where it has the hour
func TestLateDataBaseline(t *testing.T) {
	h := func(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, time.UTC) }
	type counts = map[time.Time][2]int
	type series = map[time.Time]float64
	var testCases = []struct {
		name     string
		before   counts
		series   series
		expected counts
	}{
		{"nothing", counts{}, nil, counts{}},
		{"no series: the counts before the tools", counts{h(3, 5): {10, 2}}, nil, counts{h(3, 5): {10, 2}}},
		{"empty series: the counts before the tools", counts{h(3, 5): {10, 2}}, series{}, counts{h(3, 5): {10, 2}}},
		{
			"the series point replaces the events, the commits stay",
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			series{h(3, 5): 7},
			counts{h(3, 5): {7, 2}, h(3, 6): {4, 0}},
		},
		{
			"an hour the tables did not hold before",
			counts{h(3, 6): {4, 0}},
			series{h(3, 4): 3},
			counts{h(3, 4): {3, 0}, h(3, 6): {4, 0}},
		},
		{
			"a point of zero events: commits only, or no hour at all",
			counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}},
			series{h(3, 5): 0, h(3, 6): 0, h(3, 7): 0},
			counts{h(3, 5): {0, 2}},
		},
		{
			"points that are not a number of events are not used",
			counts{h(3, 5): {10, 2}},
			series{h(3, 5): 7.5, h(3, 6): -1, h(3, 7): math.NaN(), h(3, 8): math.Inf(1), h(3, 9): 1e16},
			counts{h(3, 5): {10, 2}},
		},
	}
	for index, test := range testCases {
		got := lateDataBaseline(test.before, test.series)
		if !reflect.DeepEqual(got, test.expected) {
			t.Errorf("test number %d (%s): expected %v, got %v", index+1, test.name, test.expected, got)
		}
	}
	// A stale point makes its hour late data although nothing changed in this sync; an up to date one does not
	before := counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}, h(3, 7): {1, 1}}
	after := counts{h(3, 5): {10, 2}, h(3, 6): {4, 0}, h(3, 7): {1, 1}}
	if oldest, hours := lateDataOldest(lateDataBaseline(before, series{h(3, 5): 10, h(3, 6): 3, h(3, 7): 1, h(3, 8): 2, h(3, 9): 0}), after); !oldest.Equal(h(3, 6)) || hours != 2 {
		t.Errorf("expected 2 changed hours, the oldest %v, got %d, %v", h(3, 6), hours, oldest)
	}
}

// The events and commits of every hour of a window, counted in a database
// Needs the test PostgreSQL server: PG_DB=dbtest (and PG_PASS), like 'make dbtest'
func TestLateDataCounts(t *testing.T) {
	if os.Getenv("PG_DB") != "dbtest" {
		t.Skip("database test: set PG_DB=dbtest")
	}
	var ctx lib.Ctx
	ctx.Init()
	ctx.TestMode = true
	ctx.PgDB = "dbtest_gha2db_sync_late"
	lib.DropDatabaseIfExists(&ctx)
	if !lib.CreateDatabaseIfNeeded(&ctx) {
		t.Fatalf("failed to create database %q", ctx.PgDB)
	}
	con := lib.PgConn(&ctx)
	defer func() {
		_ = con.Close()
		lib.DropDatabaseIfExists(&ctx)
	}()
	h := func(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, time.UTC) }
	from, to := h(2, 6), h(4, 6)

	// Not counted (and nothing is printed) until all three tables exist
	for _, ddl := range []string{
		"create table gha_computed(metric text not null, dt timestamp not null, primary key(metric, dt))",
		"create table gha_events(id bigint primary key, created_at timestamp not null)",
	} {
		lib.ExecSQLWithErr(con, &ctx, ddl)
		if counts, ok := lateDataCounts(con, &ctx, from, to); ok || counts != nil {
			t.Fatalf("after %q: expected the hours not to be counted, got %v, %v", ddl, counts, ok)
		}
	}
	lib.ExecSQLWithErr(con, &ctx, "create table gha_commits(sha text primary key, dup_created_at timestamp not null)")
	counts, ok := lateDataCounts(con, &ctx, from, to)
	if !ok || len(counts) != 0 {
		t.Fatalf("empty tables: expected no hours, got %v, %v", counts, ok)
	}

	// The window starts at 'from' (inclusive) and ends before 'to'
	lib.ExecSQLWithErr(
		con,
		&ctx,
		"insert into gha_events(id, created_at) values "+
			"(1, '2026-12-03 05:10:00'), (2, '2026-12-03 05:50:59'), (3, '2026-12-03 06:00:00'), "+
			"(4, '2026-12-02 06:00:00'), (5, '2026-12-02 05:59:59'), (6, '2026-12-04 06:00:00'); "+
			"insert into gha_commits(sha, dup_created_at) values "+
			"('a', '2026-12-03 05:30:00'), ('b', '2026-12-03 09:15:00'), ('c', '2026-12-03 09:45:00'), "+
			"('d', '2026-12-04 07:00:00')",
	)
	before, ok := lateDataCounts(con, &ctx, from, to)
	expected := map[time.Time][2]int{h(2, 6): {1, 0}, h(3, 5): {2, 1}, h(3, 6): {1, 0}, h(3, 9): {0, 2}}
	if !ok || !reflect.DeepEqual(before, expected) {
		t.Fatalf("expected %v, got %v, %v", expected, before, ok)
	}

	// The tools of a sync add an event and a commit to earlier hours and remove an event
	lib.ExecSQLWithErr(
		con,
		&ctx,
		"insert into gha_events(id, created_at) values (7, '2026-12-03 02:20:00'), (8, '2026-12-04 06:30:00'); "+
			"insert into gha_commits(sha, dup_created_at) values ('e', '2026-12-03 05:59:59'); "+
			"delete from gha_events where id = 3",
	)
	after, ok := lateDataCounts(con, &ctx, from, to)
	expected = map[time.Time][2]int{h(2, 6): {1, 0}, h(3, 2): {1, 0}, h(3, 5): {2, 2}, h(3, 9): {0, 2}}
	if !ok || !reflect.DeepEqual(after, expected) {
		t.Fatalf("expected %v, got %v, %v", expected, after, ok)
	}
	if oldest, hours := lateDataOldest(before, after); !oldest.Equal(h(3, 2)) || hours != 3 {
		t.Errorf("expected 3 changed hours, the oldest %v, got %d, %v", h(3, 2), hours, oldest)
	}
	if oldest, hours := lateDataOldest(after, after); !oldest.IsZero() || hours != 0 {
		t.Errorf("expected no changed hour, got %d, %v", hours, oldest)
	}

	// The hourly events series: nothing to compare with until its table exists, and never for another last series
	if series, ok := lateDataSeries(con, &ctx, from, to); ok || series != nil {
		t.Fatalf("no series table: expected nothing, got %v, %v", series, ok)
	}
	lib.ExecSQLWithErr(
		con,
		&ctx,
		"create table sevents_h(time timestamp not null, period text not null default '', value double precision, primary key(time, period)); "+
			"insert into sevents_h(time, period, value) values "+
			"('2026-12-02 05:00:00', 'h', 9), ('2026-12-02 06:00:00', 'h', 1), ('2026-12-03 02:00:00', 'h', 0), "+
			"('2026-12-03 05:00:00', 'h', 2), ('2026-12-03 06:00:00', 'h', 1), ('2026-12-03 07:00:00', 'h', null), "+
			"('2026-12-03 09:00:00', 'h', 0), ('2026-12-04 06:00:00', 'h', 5)",
	)
	series, ok := lateDataSeries(con, &ctx, from, to)
	expectedSeries := map[time.Time]float64{h(2, 6): 1, h(3, 2): 0, h(3, 5): 2, h(3, 6): 1, h(3, 9): 0}
	if !ok || !reflect.DeepEqual(series, expectedSeries) {
		t.Fatalf("expected %v, got %v, %v", expectedSeries, series, ok)
	}
	// The series was calculated from the first state: against it the hours 02 (event added) and 06 (event removed)
	// differ, hour 05 does not (only a commit was added, which the series does not hold)
	if oldest, hours := lateDataOldest(lateDataBaseline(after, series), after); !oldest.Equal(h(3, 2)) || hours != 2 {
		t.Errorf("expected 2 changed hours, the oldest %v, got %d, %v", h(3, 2), hours, oldest)
	}
	// ... and with the counts before the tools the added commit is seen too
	if oldest, hours := lateDataOldest(lateDataBaseline(before, series), after); !oldest.Equal(h(3, 2)) || hours != 3 {
		t.Errorf("expected 3 changed hours, the oldest %v, got %d, %v", h(3, 2), hours, oldest)
	}
	ctx.LastSeries = "other_h"
	if series, ok := lateDataSeries(con, &ctx, from, to); ok || series != nil {
		t.Fatalf("another last series: expected nothing, got %v, %v", series, ok)
	}
}
