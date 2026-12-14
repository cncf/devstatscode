package devstatscode

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	lib "github.com/cncf/devstatscode"
)

// A message of more than lib.LogMsgLimit bytes is written to the logs table as its first and last halves of the
// limit with a note between them; shorter messages are not changed
func TestCapLogMsg(t *testing.T) {
	limit := lib.LogMsgLimit
	half := limit / 2
	if limit != 524288 {
		t.Errorf("expected a limit of 512 KiB, got %d", limit)
	}
	note := func(removed int) string {
		return fmt.Sprintf("\n(... %d bytes removed ...)\n", removed)
	}
	// text - n bytes of ASCII with a different character at every position of a 64 byte cycle
	text := func(n int) string {
		var b strings.Builder
		for i := 0; i < n; i++ {
			b.WriteByte(byte('0' + i%64))
		}
		return b.String()
	}
	// around - ASCII text of total bytes with the string s starting at byte at
	around := func(total, at int, s string) string {
		return text(at) + s + text(total-at-len(s))
	}
	big := text(9281556)
	var testCases = []struct {
		name     string
		msg      string
		expected string
	}{
		{"empty", "", ""},
		{"short", "ghapi2db: 1 GitHub API call(s) failed", "ghapi2db: 1 GitHub API call(s) failed"},
		{"one byte under the limit", text(limit - 1), text(limit - 1)},
		{"exactly the limit", text(limit), text(limit)},
		{"multi-byte text of exactly the limit", strings.Repeat("€", limit/3) + "ab", strings.Repeat("€", limit/3) + "ab"},
		{"one byte over the limit", text(limit + 1), text(limit + 1)[:half] + note(1) + text(limit + 1)[half+1:]},
		{"a megabyte", text(1 << 20), text(1 << 20)[:half] + note(1<<20-limit) + text(1 << 20)[1<<20-half:]},
		{"the 9.3 MB output of a failed command", big, big[:half] + note(len(big)-limit) + big[len(big)-half:]},
		// the first cut falls inside a character: the kept beginning ends before that character
		{
			"2 byte character over the first cut",
			around(limit+100, half-1, "ż"),
			text(half-1) + note(100+1) + around(limit+100, half-1, "ż")[half+100:],
		},
		{
			"3 byte character over the first cut",
			around(limit+100, half-2, "€"),
			text(half-2) + note(100+2) + around(limit+100, half-2, "€")[half+100:],
		},
		{
			"4 byte character over the first cut",
			around(limit+100, half-3, "😀"),
			text(half-3) + note(100+3) + around(limit+100, half-3, "😀")[half+100:],
		},
		{
			"a character that ends at the first cut is kept",
			around(limit+100, half-3, "€"),
			text(half-3) + "€" + note(100) + around(limit+100, half-3, "€")[half+100:],
		},
		// the second cut falls inside a character: the kept end starts after that character
		{
			"2 byte character over the second cut",
			around(limit+100, half+100-1, "ż"),
			text(half) + note(100+1) + around(limit+100, half+100-1, "ż")[half+100+1:],
		},
		{
			"4 byte character over the second cut",
			around(limit+100, half+100-1, "😀"),
			text(half) + note(100+3) + around(limit+100, half+100-1, "😀")[half+100+3:],
		},
		{
			"a character that starts at the second cut is kept",
			around(limit+100, half+100, "😀"),
			text(half) + note(100) + around(limit+100, half+100, "😀")[half+100:],
		},
		// all of it multi-byte: 3 byte characters, both cuts move
		{
			"3 byte characters only",
			strings.Repeat("€", limit),
			strings.Repeat("€", half/3) + note(3*limit-2*(half/3)*3) + strings.Repeat("€", half/3),
		},
	}
	for index, test := range testCases {
		got := lib.CapLogMsg(test.msg)
		if got != test.expected {
			t.Errorf(
				"test number %d (%s): expected %d bytes (...%q...), got %d bytes (...%q...)",
				index+1, test.name, len(test.expected), middle(test.expected, half), len(got), middle(got, half),
			)
		}
		if !utf8.ValidString(got) {
			t.Errorf("test number %d (%s): the result is not valid UTF-8", index+1, test.name)
		}
		if len(test.msg) > limit && len(got) > limit+len(note(len(test.msg))) {
			t.Errorf("test number %d (%s): the result has %d bytes", index+1, test.name, len(got))
		}
	}
	// bytes that are no UTF-8 at all: the cuts move 3 bytes at most
	raw := strings.Repeat("\x80", limit+1000)
	if got := lib.CapLogMsg(raw); got != raw[:half-3]+note(1000+6)+raw[:half-3] {
		t.Errorf("no UTF-8: got %d bytes", len(got))
	}
}

// middle - what is around byte at of s (for the failure messages)
func middle(s string, at int) string {
	from, to := at-20, at+60
	if from < 0 {
		from = 0
	}
	if to > len(s) {
		to = len(s)
	}
	if from > to {
		from = to
	}
	return s[from:to]
}
