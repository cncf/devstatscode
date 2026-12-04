package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	lib "github.com/cncf/devstatscode"
)

// captureStdout runs f with stdout redirected to a pipe (stderr silenced)
// and returns everything it printed
func captureStdout(t *testing.T, f func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = w, devNull
	done := make(chan string)
	go func() {
		var b bytes.Buffer
		_, _ = io.Copy(&b, r)
		done <- b.String()
	}()
	f()
	_ = w.Close()
	os.Stdout, os.Stderr = oldOut, oldErr
	_ = devNull.Close()
	return <-done
}

func TestLogBrokenJSON(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(wd) }()

	dt := time.Date(2015, 1, 1, 15, 0, 0, 0, time.UTC)
	chunk := []byte("{\"id\":\"1\",\"repo\":{\"name\":\"a/b\xff\"}}")
	errBroken := errors.New("broken JSON chunk")
	var ctx lib.Ctx

	// Without GHA2DB_JSON nothing is saved (no jsons/ directory is needed)
	out := captureStdout(t, func() { logBrokenJSON(&ctx, 48, 144, chunk, dt, errBroken, 1) })
	if _, err := os.Stat("jsons"); !os.IsNotExist(err) {
		t.Errorf("jsons/ should not exist: %v", err)
	}
	for _, want := range []string{
		"Error(2015-01-01-15): broken JSON chunk\n",
		// The echoed chunk is valid UTF-8: the invalid byte is dropped
		"2015-01-01 15:00:00 +0000 UTC: Cannot unmarshal:\n{\"id\":\"1\",\"repo\":{\"name\":\"a/b\"}}\nbroken JSON chunk\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("expected %q in %q", want, out)
		}
	}
	if strings.Contains(out, "cannot save") {
		t.Errorf("unexpected save error in %q", out)
	}

	// With GHA2DB_JSON the chunk is saved as is, further chunks of the
	// same line get a -n suffix
	ctx.JSONOut = true
	if err := os.Mkdir("jsons", 0755); err != nil {
		t.Fatal(err)
	}
	out = captureStdout(t, func() {
		logBrokenJSON(&ctx, 48, 144, chunk, dt, errBroken, 1)
		logBrokenJSON(&ctx, 48, 144, []byte("garbage"), dt, errBroken, 2)
	})
	if strings.Contains(out, "cannot save") {
		t.Errorf("unexpected save error in %q", out)
	}
	for name, want := range map[string][]byte{
		"error_2015-01-01-15-49-144.json":   chunk,
		"error_2015-01-01-15-49-144-2.json": []byte("garbage"),
	} {
		got, err := ioutil.ReadFile(filepath.Join("jsons", name))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s = %q, expected %q", name, got, want)
		}
	}
	files, err := ioutil.ReadDir("jsons")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Errorf("expected 2 files in jsons/, got %d", len(files))
	}

	// Saving is best effort: a missing jsons/ directory is reported, never fatal
	if err := os.RemoveAll("jsons"); err != nil {
		t.Fatal(err)
	}
	out = captureStdout(t, func() { logBrokenJSON(&ctx, 0, 4, []byte("x"), dt, errBroken, 1) })
	want := "2015-01-01-15: cannot save broken JSON: open jsons/error_2015-01-01-15-1-4.json: no such file or directory\n"
	if !strings.Contains(out, want) {
		t.Errorf("expected %q in %q", want, out)
	}
	if !strings.Contains(out, "Error(2015-01-01-15): broken JSON chunk\n") {
		t.Errorf("expected the Error line in %q", out)
	}
}

// hour - YYYY-MM-DD HH (UTC) for the OpenDigger tests
func hour(t *testing.T, s string) time.Time {
	t.Helper()
	dt, err := time.Parse("2006-01-02 15", s)
	if err != nil {
		t.Fatal(err)
	}
	return dt
}

func TestOpenDiggerFirstHour(t *testing.T) {
	first := openDiggerFirstHour()
	if !first.Equal(time.Date(2026, 9, 6, 0, 0, 0, 0, time.UTC)) || first.Location() != time.UTC {
		t.Errorf("first OpenDigger hour: %v", first)
	}
	if lib.OpenDiggerURL != "https://gharchive.open-digger.net/" {
		t.Errorf("OpenDigger URL: %s", lib.OpenDiggerURL)
	}
	if lib.OpenDiggerMaxAgeHours != 168 || lib.OpenDiggerLookbackHours != 168 {
		t.Errorf("OpenDigger hours: max age %d, lookback %d", lib.OpenDiggerMaxAgeHours, lib.OpenDiggerLookbackHours)
	}
}

// The OpenDigger hours of one run: catching up from where OpenDigger ingestion left off, then the requested range
func TestOpenDiggerHours(t *testing.T) {
	first := openDiggerFirstHour()
	// hours a..b (inclusive) as "YYYY-MM-DD HH" strings
	span := func(a, b string) (out []string) {
		for dt := hour(t, a); !dt.After(hour(t, b)); dt = dt.Add(time.Hour) {
			out = append(out, dt.Format("2006-01-02 15"))
		}
		return
	}
	join := func(parts ...[]string) (out []string) {
		for _, part := range parts {
			out = append(out, part...)
		}
		return
	}
	var testCases = []struct {
		name     string
		from, to string
		marked   []string
		lookback int
		hours    []string
		nBefore  int
	}{
		{"range before the first hour", "2026-01-01 00", "2026-09-05 23", nil, 168, nil, 0},
		{"range ends at the first hour", "2026-09-05 20", "2026-09-06 00", nil, 168, []string{"2026-09-06 00"}, 0},
		{"range crosses the first hour", "2026-09-05 22", "2026-09-06 02", nil, 168, span("2026-09-06 00", "2026-09-06 02"), 0},
		{"range after the first hour, nothing processed", "2026-12-03 10", "2026-12-03 12", nil, 168, span("2026-12-03 10", "2026-12-03 12"), 0},
		{"only the starting point recorded: nothing to catch up", "2026-12-03 10", "2026-12-03 12", []string{"2026-12-03 09"}, 168, span("2026-12-03 10", "2026-12-03 12"), 0},
		{"starting point before the era", "2026-01-01 00", "2026-09-06 01", []string{"2026-09-05 23"}, 168, span("2026-09-06 00", "2026-09-06 01"), 0},
		{
			"the next run catches up the hours that were not published",
			"2026-12-03 13", "2026-12-03 14", []string{"2026-12-03 09", "2026-12-03 10"}, 168,
			span("2026-12-03 11", "2026-12-03 14"), 2,
		},
		{
			"everything after the newest processed hour, however old",
			"2026-12-03 13", "2026-12-03 13", []string{"2026-10-01 00", "2026-10-01 01"}, 168,
			span("2026-10-01 02", "2026-12-03 13"), len(span("2026-10-01 02", "2026-12-03 12")),
		},
		{
			"a gap below the newest processed hour is checked again",
			"2026-12-03 13", "2026-12-03 13", []string{"2026-12-01 00", "2026-12-03 09", "2026-12-03 11", "2026-12-03 12"}, 168,
			join(span("2026-12-01 01", "2026-12-03 08"), []string{"2026-12-03 10", "2026-12-03 13"}), len(span("2026-12-01 01", "2026-12-03 08")) + 1,
		},
		{
			"a gap older than the lookback is given up",
			"2026-12-03 13", "2026-12-03 13", []string{"2026-11-01 00", "2026-11-01 02", "2026-12-03 12"}, 2,
			[]string{"2026-12-03 10", "2026-12-03 11", "2026-12-03 13"}, 2,
		},
		{
			"lookback boundary is inclusive",
			"2026-12-03 13", "2026-12-03 13", []string{"2026-12-01 00", "2026-12-03 12"}, 3,
			[]string{"2026-12-03 09", "2026-12-03 10", "2026-12-03 11", "2026-12-03 13"}, 3,
		},
		{
			"nothing before the oldest processed hour",
			"2026-12-03 13", "2026-12-03 13", []string{"2026-12-03 10", "2026-12-03 12"}, 168,
			[]string{"2026-12-03 11", "2026-12-03 13"}, 1,
		},
		{
			"never before the first OpenDigger hour",
			"2026-09-06 03", "2026-09-06 03", []string{"2026-09-01 00", "2026-09-06 01"}, 168,
			[]string{"2026-09-06 00", "2026-09-06 02", "2026-09-06 03"}, 2,
		},
		{
			"processed hours of the requested range are read again",
			"2026-12-03 10", "2026-12-03 12", []string{"2026-12-03 09", "2026-12-03 10", "2026-12-03 11", "2026-12-03 12"}, 168,
			span("2026-12-03 10", "2026-12-03 12"), 0,
		},
		{
			"an older range does not catch up",
			"2026-10-01 00", "2026-10-01 01", []string{"2026-12-03 09", "2026-12-03 12"}, 168,
			span("2026-10-01 00", "2026-10-01 01"), 0,
		},
		{
			"an older range partly processed: only gaps below it inside the lookback",
			"2026-12-03 05", "2026-12-03 06", []string{"2026-12-03 01", "2026-12-03 03", "2026-12-03 12"}, 168,
			[]string{"2026-12-03 02", "2026-12-03 04", "2026-12-03 05", "2026-12-03 06"}, 2,
		},
		{"end before start", "2026-12-03 12", "2026-12-03 10", []string{"2026-12-03 01"}, 168, nil, 0},
	}
	for index, test := range testCases {
		marked := []time.Time{}
		for _, m := range test.marked {
			marked = append(marked, hour(t, m))
		}
		hours, nBefore := openDiggerHours(hour(t, test.from), hour(t, test.to), first, marked, test.lookback)
		got := []string{}
		for _, dt := range hours {
			got = append(got, dt.Format("2006-01-02 15"))
		}
		if strings.Join(got, ",") != strings.Join(test.hours, ",") || nBefore != test.nBefore {
			t.Errorf("test number %d (%s): expected %d before, %v, got %d before, %v", index+1, test.name, test.nBefore, test.hours, nBefore, got)
		}
	}
}

// odEvent - a GH Archive format event line
func odEvent(id, eType, repo, actor, createdAt string) string {
	return fmt.Sprintf(
		`{"id":"%s","type":"%s","actor":{"id":1,"login":"%s"},"repo":{"id":2,"name":"%s"},"payload":{},"public":true,"created_at":"%s"}`,
		id, eType, actor, repo, createdAt,
	)
}

// The filter half of the OpenDigger pass: repositories, actors and the age guard
func TestKeepOpenDiggerEvent(t *testing.T) {
	var ctx lib.Ctx
	dt := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	forg := map[string]struct{}{"org": {}}
	ev := func(repo string, createdAt time.Time) lib.Event {
		return lib.Event{ID: "1", Type: "WatchEvent", Repo: lib.Repo{ID: 2, Name: repo}, Actor: lib.Actor{ID: 1, Login: "a"}, CreatedAt: createdAt}
	}
	var testCases = []struct {
		name      string
		repo      string
		createdAt time.Time
		found     int
		old       int
		kept      int
	}{
		{"another repository", "other/repo", dt, 0, 0, 0},
		{"no repository name", "", dt, 0, 0, 0},
		{"created in the hour", "org/repo", dt.Add(30 * time.Minute), 1, 0, 1},
		{"created 53 hours earlier (a late push)", "org/repo", dt.Add(-53 * time.Hour), 1, 0, 1},
		{"created exactly 168 hours earlier", "org/repo", dt.Add(-168 * time.Hour), 1, 0, 1},
		{"created 168 hours and a second earlier", "org/repo", dt.Add(-168*time.Hour - time.Second), 1, 1, 0},
		{"created months earlier", "org/repo", time.Date(2026, 6, 2, 10, 0, 0, 0, time.UTC), 1, 1, 0},
		{"no creation time", "org/repo", time.Time{}, 1, 1, 0},
		{"created after the hour", "org/repo", dt.Add(2 * time.Hour), 1, 0, 1},
	}
	for index, test := range testCases {
		var (
			st   odStats
			kept []lib.Event
		)
		h := ev(test.repo, test.createdAt)
		keepOpenDiggerEvent(&ctx, &h, dt, forg, nil, nil, nil, &kept, &st)
		if st.found != test.found || st.old != test.old || len(kept) != test.kept {
			t.Errorf("test number %d (%s): expected found %d, old %d, kept %d, got found %d, old %d, kept %d", index+1, test.name, test.found, test.old, test.kept, st.found, st.old, len(kept))
		}
	}
	// the actors filter applies like on the GH Archive path
	lib.FatalOnError(os.Setenv("GHA2DB_ACTORS_FILTER", "1"))
	lib.FatalOnError(os.Setenv("GHA2DB_ACTORS_FORBID", "^a$"))
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() {
		_ = os.Unsetenv("GHA2DB_ACTORS_FILTER")
		_ = os.Unsetenv("GHA2DB_ACTORS_FORBID")
		_ = os.Unsetenv("GHA2DB_SKIPLOG")
	}()
	var fctx lib.Ctx
	fctx.Init()
	var (
		st   odStats
		kept []lib.Event
	)
	h := ev("org/repo", dt)
	keepOpenDiggerEvent(&fctx, &h, dt, forg, nil, nil, nil, &kept, &st)
	if st.found != 0 || len(kept) != 0 {
		t.Errorf("forbidden actor: found %d, kept %d", st.found, len(kept))
	}
}

func TestReadOpenDiggerLine(t *testing.T) {
	long := strings.Repeat("x", 100)
	input := "a\n\n" + long + "\nlast"
	br := bufio.NewReaderSize(strings.NewReader(input), 16)
	var (
		buf  []byte
		line []byte
		err  error
		got  []string
	)
	for {
		line, buf, err = readOpenDiggerLine(br, buf)
		got = append(got, string(line))
		if err != nil {
			break
		}
	}
	if err != io.EOF {
		t.Errorf("expected EOF, got %v", err)
	}
	want := []string{"a\n", "\n", long + "\n", "last"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("lines: expected %q, got %q", want, got)
	}
	// an empty stream
	br = bufio.NewReader(strings.NewReader(""))
	line, _, err = readOpenDiggerLine(br, nil)
	if len(line) != 0 || err != io.EOF {
		t.Errorf("empty stream: %q, %v", line, err)
	}
}

// gz - gzip the text
func gz(t *testing.T, text string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	if _, err := w.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// One attempt at an OpenDigger hour against a local server: nothing is stored because no event is kept
func TestFetchOpenDiggerHour(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	dt := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	other := odEvent("1", "WatchEvent", "other/repo", "a", "2026-12-03T12:00:01Z")
	old := odEvent("2", "PullRequestEvent", "org/repo", "a", "2026-06-02T10:00:00Z")
	good := gz(t, other+"\n"+old+"\n\n"+other+"\n"+old)
	bodies := map[string]struct {
		status int
		body   []byte
	}{
		"/2026-12-03-12.json.gz": {200, good},
		"/2026-12-03-13.json.gz": {404, []byte("not found")},
		"/2026-12-03-14.json.gz": {503, []byte("unavailable")},
		"/2026-12-03-15.json.gz": {200, good[:len(good)-12]},
		"/2026-12-03-16.json.gz": {200, []byte("this is not gzip")},
		"/2026-12-03-17.json.gz": {200, gz(t, "")},
		"/2026-12-03-18.json.gz": {200, gz(t, other+"\n{\"id\":\"3\"\n"+other+"\n")},
		"/2026-12-03-19.json.gz": {403, []byte("forbidden")},
		"/2026-12-03-20.json.gz": {200, append(gz(t, other+"\n"), gz(t, old+"\n")...)},
		"/2026-12-03-21.json.gz": {200, []byte{}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/2026-12-03-22.json.gz" {
			// drop the connection without an answer
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
			return
		}
		b, ok := bodies[r.URL.Path]
		if !ok {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(b.status)
		_, _ = w.Write(b.body)
	}))
	defer srv.Close()
	var ctx lib.Ctx
	ctx.HTTPTimeout = 1
	start, whole := openDiggerLimits(&ctx, 1)
	forg := map[string]struct{}{"org": {}}
	var testCases = []struct {
		name   string
		file   string
		reason string
		isErr  bool
		st     odStats
	}{
		{"processed: empty lines are not counted, the last line needs no line end", "2026-12-03-12", "", false, odStats{jsons: 4, found: 2, old: 2}},
		{"not published", "2026-12-03-13", odNotPublished, false, odStats{}},
		{"server problem", "2026-12-03-14", "HTTP status 503", false, odStats{}},
		{"truncated file", "2026-12-03-15", odBrokenStream, true, odStats{}},
		{"not a gzip file", "2026-12-03-16", odBrokenStream, true, odStats{}},
		{"empty file", "2026-12-03-17", "", false, odStats{}},
		{"damaged line", "2026-12-03-18", "", false, odStats{jsons: 3, broken: 1}},
		{"forbidden is not 'not published'", "2026-12-03-19", "HTTP status 403", false, odStats{}},
		{"two gzip members", "2026-12-03-20", "", false, odStats{jsons: 2, found: 1, old: 1}},
		{"no body at all", "2026-12-03-21", odBrokenStream, true, odStats{}},
		{"connection dropped", "2026-12-03-22", odRequestNotCompleted, true, odStats{}},
	}
	for index, test := range testCases {
		var (
			st     odStats
			reason string
			err    error
		)
		stored := 0
		store := func(events []lib.Event, st *odStats) { stored += len(events) }
		captureStdout(t, func() {
			st, reason, err = fetchOpenDiggerHour(&ctx, srv.URL+"/"+test.file+".json.gz", start, whole, dt, forg, nil, nil, nil, store)
		})
		if reason != test.reason || (err != nil) != test.isErr || stored != 0 {
			t.Errorf("test number %d (%s): expected reason %q, error %v, got %q, %v, stored %d", index+1, test.name, test.reason, test.isErr, reason, err, stored)
			continue
		}
		if reason == "" && st != test.st {
			t.Errorf("test number %d (%s): expected %+v, got %+v", index+1, test.name, test.st, st)
		}
	}
	// a server that does not answer at all
	closed := httptest.NewServer(http.NotFoundHandler())
	url := closed.URL
	closed.Close()
	nothing := func(events []lib.Event, st *odStats) {}
	_, reason, err := fetchOpenDiggerHour(&ctx, url+"/2026-12-03-12.json.gz", start, whole, dt, forg, nil, nil, nil, nothing)
	if reason != odRequestNotCompleted || err == nil {
		t.Errorf("no server: reason %q, error %v", reason, err)
	}
}

// The events of the project are handed over for storing in file order, once when the stream ended cleanly and
// earlier whenever odFlushEvents of them are waiting
func TestFetchOpenDiggerHourStores(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	dt := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	other := odEvent("1", "WatchEvent", "other/repo", "a", "2026-12-03T12:00:01Z")
	old := odEvent("2", "PullRequestEvent", "org/repo", "a", "2026-06-02T10:00:00Z")
	ok1 := odEvent("11", "WatchEvent", "org/repo", "a", "2026-12-03T12:00:01Z")
	ok2 := odEvent("12", "ForkEvent", "org/other", "b", "2026-12-03T11:00:01Z")
	var many bytes.Buffer
	for i := 0; i < odFlushEvents+1; i++ {
		many.WriteString(odEvent(fmt.Sprintf("%d", 100000+i), "WatchEvent", "org/repo", "a", "2026-12-03T12:00:01Z"))
		many.WriteString("\n")
		if i%1000 == 0 {
			many.WriteString(other + "\n")
		}
	}
	bodies := map[string][]byte{
		"/2026-12-03-12.json.gz": gz(t, ok1+"\n"+other+"\n"+old+"\n"+ok2+"\n"),
		"/2026-12-03-13.json.gz": gz(t, many.String()),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bodies[r.URL.Path])
	}))
	defer srv.Close()
	var ctx lib.Ctx
	ctx.HTTPTimeout = 1
	start, whole := openDiggerLimits(&ctx, 1)
	forg := map[string]struct{}{"org": {}}
	ids := []string{}
	calls := []int{}
	store := func(events []lib.Event, st *odStats) {
		calls = append(calls, len(events))
		for _, ev := range events {
			ids = append(ids, ev.ID)
		}
		st.events += len(events)
	}
	st, reason, err := fetchOpenDiggerHour(&ctx, srv.URL+"/2026-12-03-12.json.gz", start, whole, dt, forg, nil, nil, nil, store)
	if reason != "" || err != nil || st != (odStats{jsons: 4, found: 3, events: 2, old: 1}) {
		t.Errorf("small hour: reason %q, error %v, %+v", reason, err, st)
	}
	if strings.Join(ids, ",") != "11,12" || len(calls) != 1 {
		t.Errorf("small hour: stored %v in %v", ids, calls)
	}
	ids, calls = []string{}, []int{}
	st, reason, err = fetchOpenDiggerHour(&ctx, srv.URL+"/2026-12-03-13.json.gz", start, whole, dt, forg, nil, nil, nil, store)
	n := odFlushEvents + 1
	if reason != "" || err != nil || st != (odStats{jsons: n + 6, found: n, events: n}) {
		t.Errorf("big hour: reason %q, error %v, %+v", reason, err, st)
	}
	if len(calls) != 2 || calls[0] != odFlushEvents || calls[1] != 1 || len(ids) != n || ids[0] != "100000" || ids[n-1] != fmt.Sprintf("%d", 100000+n-1) {
		t.Errorf("big hour: stored %d in %v", len(ids), calls)
	}
}

// The lock of an event id: the same id always gets the same lock, ids that follow each other get different ones
func TestOdEventLock(t *testing.T) {
	if odEventLock("22231094188") != odEventLock("22231094188") {
		t.Errorf("the same event id must get the same lock")
	}
	seen := map[*sync.Mutex]struct{}{}
	for i := 0; i < len(odEventLocks); i++ {
		seen[odEventLock(fmt.Sprintf("%d", 22231094188+i))] = struct{}{}
	}
	if len(seen) != len(odEventLocks) {
		t.Errorf("expected %d different locks, got %d", len(odEventLocks), len(seen))
	}
	// an id that is not a number still gets a lock
	for _, id := range []string{"", "abc", "-5"} {
		if odEventLock(id) != &odEventLocks[0] {
			t.Errorf("id %q: expected the first lock", id)
		}
	}
}

// The time limits of an attempt: the GH Archive one for the start of the answer, lib.OpenDiggerTimeoutFactor times
// as long for the whole file, none without a GH Archive limit
func TestOpenDiggerLimits(t *testing.T) {
	var testCases = []struct {
		timeout int
		trial   int
		start   time.Duration
		whole   time.Duration
	}{
		{timeout: 3, trial: 1, start: 3 * time.Minute, whole: 15 * time.Minute},
		{timeout: 3, trial: 2, start: 6 * time.Minute, whole: 30 * time.Minute},
		{timeout: 3, trial: 5, start: 15 * time.Minute, whole: 75 * time.Minute},
		{timeout: 1, trial: 1, start: time.Minute, whole: 5 * time.Minute},
		{timeout: 2, trial: 3, start: 6 * time.Minute, whole: 30 * time.Minute},
		{timeout: 0, trial: 1, start: 0, whole: 0},
		{timeout: 0, trial: 4, start: 0, whole: 0},
		{timeout: -1, trial: 2, start: 0, whole: 0},
	}
	for index, test := range testCases {
		var ctx lib.Ctx
		ctx.HTTPTimeout = test.timeout
		start, whole := openDiggerLimits(&ctx, test.trial)
		if start != test.start || whole != test.whole {
			t.Errorf("test number %d: expected %v, %v, got %v, %v", index+1, test.start, test.whole, start, whole)
		}
	}
}

// The start of the answer and the whole file have their own time limits: a file that takes longer than the first
// one is read to its end, the limits end an answer that does not start and a file that does not finish
func TestFetchOpenDiggerHourTimeLimits(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	dt := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	ok1 := odEvent("11", "WatchEvent", "org/repo", "a", "2026-12-03T12:00:01Z")
	ok2 := odEvent("12", "ForkEvent", "org/other", "b", "2026-12-03T11:00:01Z")
	body := gz(t, ok1+"\n"+ok2+"\n")
	half := len(body) / 2
	const pause = 1200 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// wait - a pause of the answer, cut short when the client is gone
		wait := func(d time.Duration) {
			select {
			case <-time.After(d):
			case <-r.Context().Done():
			}
		}
		flush := func() {
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		switch r.URL.Path {
		case "/fast.json.gz":
			_, _ = w.Write(body)
		case "/slow.json.gz":
			// the answer starts at once, its second half follows after the pause
			_, _ = w.Write(body[:half])
			flush()
			wait(pause)
			_, _ = w.Write(body[half:])
		case "/stalled.json.gz":
			_, _ = w.Write(body[:half])
			flush()
			wait(time.Minute)
		case "/headers.json.gz":
			w.WriteHeader(200)
			flush()
			wait(time.Minute)
		case "/silent.json.gz":
			wait(time.Minute)
		}
	}))
	defer srv.Close()
	var ctx lib.Ctx
	forg := map[string]struct{}{"org": {}}
	const start = 500 * time.Millisecond
	var testCases = []struct {
		name   string
		file   string
		start  time.Duration
		whole  time.Duration
		reason string
		stored int
		min    time.Duration
		max    time.Duration
	}{
		{"a file slower than the limit for the start of the answer is read", "slow", start, time.Minute, "", 2, pause, time.Minute},
		{"no limits", "fast", 0, 0, "", 2, 0, time.Minute},
		{"the file does not finish in time", "stalled", start, 3 * start, odTimeLimit, 0, 3 * start, 30 * time.Second},
		{"nothing follows the headers", "headers", start, 3 * start, odTimeLimit, 0, 3 * start, 30 * time.Second},
		{"the answer does not start in time", "silent", start, time.Minute, odRequestNotCompleted, 0, start, 30 * time.Second},
	}
	for index, test := range testCases {
		stored := 0
		store := func(events []lib.Event, st *odStats) { stored += len(events) }
		began := time.Now()
		_, reason, err := fetchOpenDiggerHour(&ctx, srv.URL+"/"+test.file+".json.gz", test.start, test.whole, dt, forg, nil, nil, nil, store)
		took := time.Since(began)
		if reason != test.reason || (err != nil) != (test.reason != "") || stored != test.stored {
			t.Errorf("test number %d (%s): expected reason %q, stored %d, got %q, %v, stored %d", index+1, test.name, test.reason, test.stored, reason, err, stored)
		}
		if took < test.min || took > test.max {
			t.Errorf("test number %d (%s): took %v, expected %v - %v", index+1, test.name, took, test.min, test.max)
		}
	}
}

// An hour that is not published or cannot be read is reported, never fatal, and needs no database
func TestGetOpenDiggerJSONWithoutData(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	lib.FatalOnError(os.Setenv("GHA2DB_HTTP_RETRY", "2"))
	defer func() {
		_ = os.Unsetenv("GHA2DB_SKIPLOG")
		_ = os.Unsetenv("GHA2DB_HTTP_RETRY")
		_ = os.Unsetenv("GHA2DB_OPENDIGGER_URL")
	}()
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if strings.HasSuffix(r.URL.Path, "/2026-12-03-13.json.gz") {
			w.WriteHeader(404)
			return
		}
		w.WriteHeader(502)
	}))
	defer srv.Close()
	lib.FatalOnError(os.Setenv("GHA2DB_OPENDIGGER_URL", srv.URL+"/od"))
	var ctx lib.Ctx
	ctx.Init()
	if ctx.OpenDiggerURL != srv.URL+"/od/" || ctx.HTTPRetry != 2 {
		t.Fatalf("context: %q, %d", ctx.OpenDiggerURL, ctx.HTTPRetry)
	}
	// the sleeps between attempts are random (1-20 s): one attempt is enough here
	ctx.HTTPRetry = 1
	var res odResult
	out := captureStdout(t, func() {
		res = getOpenDiggerJSON(nil, &ctx, time.Date(2026, 12, 3, 13, 0, 0, 0, time.UTC), nil, nil, nil, nil, nil)
	})
	if res.status != odNotAvailable || requests != 1 || strings.Contains(out, "OpenDigger") {
		t.Errorf("not published: status %d, requests %d, output %q", res.status, requests, out)
	}
	requests = 0
	out = captureStdout(t, func() {
		res = getOpenDiggerJSON(nil, &ctx, time.Date(2026, 12, 3, 14, 0, 0, 0, time.UTC), nil, nil, nil, nil, nil)
	})
	fn := srv.URL + "/od/2026-12-03-14.json.gz"
	if res.status != odNotFetched || requests != 1 ||
		!strings.Contains(out, "OpenDigger: "+fn+": attempt 1 of 1: HTTP status 502\n") ||
		!strings.HasSuffix(out, "OpenDigger: "+fn+": not fetched, the hour stays pending\n") {
		t.Errorf("server problem: status %d, requests %d, output %q", res.status, requests, out)
	}
}

// Without the targeted postprocess scripts the pass only says so; nothing to do without stored events
func TestOpenDiggerPostprocessWithoutScripts(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	var ctx lib.Ctx
	ctx.DataDir = t.TempDir() + "/"
	out := captureStdout(t, func() { openDiggerPostprocess(&ctx, nil) })
	if out != "" {
		t.Errorf("no events: output %q", out)
	}
	out = captureStdout(t, func() { openDiggerPostprocess(&ctx, []int64{1000000000003, 1000000000001}) })
	if !strings.HasSuffix(out, "OpenDigger: targeted postprocess not run for 2 event(s): util_sql/postprocess_texts_ids.sql is not available\n") {
		t.Errorf("no scripts: output %q", out)
	}
	// the scripts are looked for in the data directory, in the working directory with GHA2DB_LOCAL
	lib.FatalOnError(os.MkdirAll(ctx.DataDir+"util_sql", 0755))
	lib.FatalOnError(ioutil.WriteFile(ctx.DataDir+"util_sql/postprocess_texts_ids.sql", []byte("select 1"), 0644))
	out = captureStdout(t, func() { openDiggerPostprocess(&ctx, []int64{5}) })
	if !strings.HasSuffix(out, "OpenDigger: targeted postprocess not run for 1 event(s): util_sql/postprocess_labels_ids.sql is not available\n") {
		t.Errorf("one script: output %q", out)
	}
	if len(odPostprocessScripts) != 3 || odPostprocessScripts[2] != "util_sql/postprocess_issues_prs_ids.sql" {
		t.Errorf("scripts: %v", odPostprocessScripts)
	}
}
