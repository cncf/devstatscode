package main

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	lib "github.com/cncf/devstatscode"
	"github.com/google/go-github/v38/github"
)

// resetAPIFailures - forget the calls given up so far (the tests share the process)
func resetAPIFailures() {
	gAPIFailuresMtx.Lock()
	defer gAPIFailuresMtx.Unlock()
	gAPIFailed = nil
}

// The pause before the next try: 2, 4, 8, ... seconds, never more than GHA2DB_MAX_GHAPI_WAIT, none after the last try
func TestAPIRetryPause(t *testing.T) {
	sec := func(n int) time.Duration { return time.Duration(n) * time.Second }
	var testCases = []struct {
		retries  int
		maxWait  int
		expected []time.Duration
	}{
		// the defaults: 34 seconds in total
		{6, 10, []time.Duration{sec(2), sec(4), sec(8), sec(10), sec(10), 0}},
		{6, 0, []time.Duration{0, 0, 0, 0, 0, 0}},
		{6, 3, []time.Duration{sec(2), sec(3), sec(3), sec(3), sec(3), 0}},
		{3, 3600, []time.Duration{sec(2), sec(4), 0}},
		{1, 10, []time.Duration{0}},
		{8, 100, []time.Duration{sec(2), sec(4), sec(8), sec(16), sec(32), sec(64), sec(100), 0}},
		{2, -5, []time.Duration{0, 0}},
	}
	for index, test := range testCases {
		ctx := &lib.Ctx{MaxGHAPIRetry: test.retries, MaxGHAPIWaitSeconds: test.maxWait}
		got := []time.Duration{}
		for try := 1; try <= test.retries; try++ {
			got = append(got, apiRetryPause(ctx, try))
		}
		if !reflect.DeepEqual(got, test.expected) {
			t.Errorf("test number %d: expected %v, got %v", index+1, test.expected, got)
		}
	}
	ctx := &lib.Ctx{MaxGHAPIRetry: 100, MaxGHAPIWaitSeconds: 7}
	for _, try := range []int{0, -1, 40, 64, 99} {
		if got := apiRetryPause(ctx, try); got != map[bool]time.Duration{true: 0, false: sec(7)}[try < 1] {
			t.Errorf("try %d: got %v", try, got)
		}
	}
}

// The calls given up are counted, the first ten are named
func TestAPIFailuresLine(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	resetAPIFailures()
	defer resetAPIFailures()
	if line, n := apiFailuresLine(); line != "" || n != 0 {
		t.Errorf("nothing failed: got %q, %d", line, n)
	}
	// named in alphabetical order whatever thread reported first
	apiFailed("org/repo pull request 195")
	apiFailed("org/repo issue events")
	line, n := apiFailuresLine()
	expected := "ghapi2db: 2 GitHub API call(s) failed after all retries, the data may be incomplete: org/repo issue events; org/repo pull request 195"
	if line != expected || n != 2 {
		t.Errorf("expected %q, 2, got %q, %d", expected, line, n)
	}
	for i := 0; i < 11; i++ {
		apiFailed("a")
	}
	line, n = apiFailuresLine()
	if n != 13 || !strings.HasSuffix(line, ": a; a; a; a; a; a; a; a; a; a and 3 more") || strings.Count(line, ";") != apiFailuresShown-1 {
		t.Errorf("13 failures: got %q, %d", line, n)
	}
}

// After apiFailuresPatience calls were given up in a run a failing call is not tried again
func TestAPIRetryAllowed(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	resetAPIFailures()
	defer resetAPIFailures()
	for i := 0; i < apiFailuresPatience; i++ {
		if !apiRetryAllowed() {
			t.Errorf("%d call(s) given up: a failing call must still be tried again", i)
		}
		apiFailed("org/repo PRs")
	}
	for i := 0; i < 3; i++ {
		if apiRetryAllowed() {
			t.Errorf("%d calls given up: a failing call must not be tried again", apiFailuresPatience+i)
		}
		apiFailed("org/repo PRs")
	}
	if _, n := apiFailuresLine(); n != apiFailuresPatience+3 {
		t.Errorf("expected %d calls given up, got %d", apiFailuresPatience+3, n)
	}
}

// apiPage tries an HTTP 5xx answer, a 401 and a call without any answer again; what it gives up is remembered
func TestAPIPageRetries(t *testing.T) {
	lib.FatalOnError(os.Setenv("GHA2DB_SKIPLOG", "1"))
	defer func() { _ = os.Unsetenv("GHA2DB_SKIPLOG") }()
	defer resetAPIFailures()
	answer := func(status int) *github.Response {
		return &github.Response{Response: &http.Response{StatusCode: status}}
	}
	apiErr := func(status int) error {
		return &github.ErrorResponse{Response: &http.Response{StatusCode: status, Request: &http.Request{Method: "GET", URL: &url.URL{Path: "/x"}}}}
	}
	noAnswer := &url.Error{Op: "Get", URL: "https://api.github.com/x", Err: io.EOF}
	type step struct {
		resp *github.Response
		more bool
		err  error
	}
	var testCases = []struct {
		name     string
		lost     int // the calls given up earlier in the run
		retries  int
		steps    []step
		expected bool
		calls    int
		failures []string
	}{
		{"works at once", 0, 3, []step{{answer(200), true, nil}}, true, 1, nil},
		{"503 twice, then the page", 0, 3, []step{{answer(503), false, apiErr(503)}, {answer(503), false, apiErr(503)}, {answer(200), true, nil}}, true, 3, nil},
		{"504, then the last page", 0, 6, []step{{answer(504), false, apiErr(504)}, {answer(200), false, nil}}, false, 2, nil},
		{"no answer, then the page", 0, 3, []step{{nil, false, noAnswer}, {answer(200), true, nil}}, true, 2, nil},
		{"503 on every try", 0, 3, []step{{answer(503), false, apiErr(503)}, {answer(503), false, apiErr(503)}, {answer(503), false, apiErr(503)}}, false, 3, []string{"org/repo PRs"}},
		{"no answer on every try", 0, 2, []step{{nil, false, noAnswer}, {nil, false, noAnswer}}, false, 2, []string{"org/repo PRs"}},
		{"500, no answer, 502: given up", 0, 3, []step{{answer(500), false, apiErr(500)}, {nil, false, noAnswer}, {answer(502), false, apiErr(502)}}, false, 3, []string{"org/repo PRs"}},
		{"one try only", 0, 1, []step{{answer(503), false, apiErr(503)}}, false, 1, []string{"org/repo PRs"}},
		{"404 is no failure", 0, 3, []step{{answer(404), false, apiErr(404)}}, false, 1, nil},
		{"410 is no failure", 0, 3, []step{{answer(410), false, apiErr(410)}}, false, 1, nil},
		{"422 is skipped at once", 0, 3, []step{{answer(422), false, apiErr(422)}}, false, 1, nil},
		{"an error with an answer is skipped at once", 0, 3, []step{{answer(200), false, errors.New("invalid character")}}, false, 1, nil},
		// "Bad credentials" for a good token: the next try uses another token
		{"401, then the page", 0, 3, []step{{answer(401), false, apiErr(401)}, {answer(200), true, nil}}, true, 2, nil},
		{"401 on every try", 0, 2, []step{{answer(401), false, apiErr(401)}, {answer(401), false, apiErr(401)}}, false, 2, []string{"org/repo PRs"}},
		// GitHub is not answering: after apiFailuresPatience calls given up a failing call is not tried again
		{"one call left before the limit: all tries", apiFailuresPatience - 1, 2, []step{{answer(503), false, apiErr(503)}, {answer(503), false, apiErr(503)}}, false, 2, []string{"org/repo PRs"}},
		{"503 at the limit: one try", apiFailuresPatience, 3, []step{{answer(503), false, apiErr(503)}}, false, 1, []string{"org/repo PRs"}},
		{"401 at the limit: one try", apiFailuresPatience, 3, []step{{answer(401), false, apiErr(401)}}, false, 1, []string{"org/repo PRs"}},
		{"no answer at the limit: one try", apiFailuresPatience + 5, 3, []step{{nil, false, noAnswer}}, false, 1, []string{"org/repo PRs"}},
		{"a call that works at the limit", apiFailuresPatience, 3, []step{{answer(200), true, nil}}, true, 1, nil},
		{"404 at the limit is no failure", apiFailuresPatience, 3, []step{{answer(404), false, apiErr(404)}}, false, 1, nil},
	}
	for index, test := range testCases {
		resetAPIFailures()
		for i := 0; i < test.lost; i++ {
			apiFailed("earlier")
		}
		ctx := &lib.Ctx{MaxGHAPIRetry: test.retries, MaxGHAPIWaitSeconds: 0}
		calls := 0
		got := apiPage(ctx, "org/repo PRs", func() (*github.Response, bool, error) {
			s := test.steps[calls]
			calls++
			return s.resp, s.more, s.err
		})
		gAPIFailuresMtx.Lock()
		failures := append([]string(nil), gAPIFailed[test.lost:]...)
		gAPIFailuresMtx.Unlock()
		if got != test.expected || calls != test.calls || !reflect.DeepEqual(failures, test.failures) {
			t.Errorf("test number %d (%s): expected %v after %d call(s), failures %v; got %v after %d, %v", index+1, test.name, test.expected, test.calls, test.failures, got, calls, failures)
		}
	}
}
