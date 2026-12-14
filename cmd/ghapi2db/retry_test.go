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

// apiPageStop asks about every HTTP 5xx or 401 answer before it is handled: a stopped call is not tried again and
// is not remembered as failed; everything else is apiPage
func TestAPIPageStop(t *testing.T) {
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
	// stop on the gateway answers, like the events feed does
	tooBig := func(resp *github.Response) bool { return feedPageTooBig(resp) }
	never := func(resp *github.Response) bool { return false }
	var testCases = []struct {
		name     string
		lost     int
		stop     func(*github.Response) bool
		steps    []step
		expected bool
		calls    int
		asked    []int // the statuses stop was asked about
		failures []string
	}{
		{"502: stopped at once", 0, tooBig, []step{{answer(502), false, apiErr(502)}}, false, 1, []int{502}, nil},
		{"504: stopped at once", 0, tooBig, []step{{answer(504), false, apiErr(504)}}, false, 1, []int{504}, nil},
		{"503 is tried again, the 502 after it stops", 0, tooBig, []step{{answer(503), false, apiErr(503)}, {answer(502), false, apiErr(502)}}, false, 2, []int{503, 502}, nil},
		{"500 and 503 are tried again", 0, tooBig, []step{{answer(500), false, apiErr(500)}, {answer(503), false, apiErr(503)}, {answer(200), true, nil}}, true, 3, []int{500, 503}, nil},
		{"503 on every try is given up", 0, tooBig, []step{{answer(503), false, apiErr(503)}, {answer(503), false, apiErr(503)}, {answer(503), false, apiErr(503)}}, false, 3, []int{503, 503, 503}, []string{"org/repo events page 1"}},
		{"401 is asked about too", 0, tooBig, []step{{answer(401), false, apiErr(401)}, {answer(200), false, nil}}, false, 2, []int{401}, nil},
		{"a page that works is not asked about", 0, tooBig, []step{{answer(200), true, nil}}, true, 1, nil, nil},
		{"404, 422, no answer are not asked about", 0, tooBig, []step{{nil, false, noAnswer}, {answer(422), false, apiErr(422)}}, false, 2, nil, nil},
		{"404 is not asked about", 0, tooBig, []step{{answer(404), false, apiErr(404)}}, false, 1, nil, nil},
		{"stop that says no: 502 on every try is given up", 0, never, []step{{answer(502), false, apiErr(502)}, {answer(502), false, apiErr(502)}, {answer(502), false, apiErr(502)}}, false, 3, []int{502, 502, 502}, []string{"org/repo events page 1"}},
		{"no stop function: 502 on every try is given up", 0, nil, []step{{answer(502), false, apiErr(502)}, {answer(502), false, apiErr(502)}, {answer(502), false, apiErr(502)}}, false, 3, nil, []string{"org/repo events page 1"}},
		// GitHub is not answering (apiFailuresPatience): a 502 still stops without a failure, a 503 is one try
		{"502 at the limit: stopped, no failure", apiFailuresPatience, tooBig, []step{{answer(502), false, apiErr(502)}}, false, 1, []int{502}, nil},
		{"503 at the limit: one try", apiFailuresPatience, tooBig, []step{{answer(503), false, apiErr(503)}}, false, 1, []int{503}, []string{"org/repo events page 1"}},
	}
	for index, test := range testCases {
		resetAPIFailures()
		for i := 0; i < test.lost; i++ {
			apiFailed("earlier")
		}
		ctx := &lib.Ctx{MaxGHAPIRetry: 3, MaxGHAPIWaitSeconds: 0}
		calls := 0
		var asked []int
		stop := test.stop
		if stop != nil {
			stop = func(resp *github.Response) bool {
				asked = append(asked, resp.StatusCode)
				return test.stop(resp)
			}
		}
		got := apiPageStop(ctx, "org/repo events page 1", func() (*github.Response, bool, error) {
			s := test.steps[calls]
			calls++
			return s.resp, s.more, s.err
		}, stop)
		gAPIFailuresMtx.Lock()
		failures := append([]string(nil), gAPIFailed[test.lost:]...)
		gAPIFailuresMtx.Unlock()
		if got != test.expected || calls != test.calls || !reflect.DeepEqual(asked, test.asked) || !reflect.DeepEqual(failures, test.failures) {
			t.Errorf(
				"test number %d (%s): expected %v after %d call(s), asked about %v, failures %v; got %v after %d, %v, %v",
				index+1, test.name, test.expected, test.calls, test.asked, test.failures, got, calls, asked, failures,
			)
		}
	}
}

// The page sizes of the events feed: 100, then 10, then 1 events per page
func TestFeedPageSizes(t *testing.T) {
	if !reflect.DeepEqual(feedPageSizes, []int{100, 10, 1}) || feedPerPage != 100 || feedMaxPages != 3 {
		t.Errorf("unexpected feed page sizes: %v, %d per page, %d pages", feedPageSizes, feedPerPage, feedMaxPages)
	}
	for _, test := range [][2]int{{100, 10}, {10, 1}, {1, 0}, {0, 0}, {50, 10}, {5, 1}, {1000, 100}} {
		if got := feedSmallerPage(test[0]); got != test[1] {
			t.Errorf("after %d events per page: expected %d, got %d", test[0], test[1], got)
		}
	}
	// a page of a smaller size starts where a page of a bigger size does, and the feed's 300 events are whole pages
	for i, size := range feedPageSizes {
		if (feedPerPage*feedMaxPages)%size != 0 || (i > 0 && feedPageSizes[i-1]%size != 0) {
			t.Errorf("page size %d does not divide the feed or the size before it", size)
		}
	}
	for _, test := range []struct {
		status   int
		expected bool
	}{{502, true}, {504, true}, {500, false}, {503, false}, {401, false}, {200, false}, {404, false}, {422, false}} {
		if got := feedPageTooBig(&github.Response{Response: &http.Response{StatusCode: test.status}}); got != test.expected {
			t.Errorf("status %d: expected %v, got %v", test.status, test.expected, got)
		}
	}
	if feedPageTooBig(nil) {
		t.Errorf("no answer is not a page that is too big")
	}
}
