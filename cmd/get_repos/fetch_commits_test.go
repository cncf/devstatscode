package main

import (
	"strings"
	"testing"
)

// A full commit id is 40 hex characters in a SHA-1 git repository and 64 in a SHA-256 one
func TestValidSHA(t *testing.T) {
	sha1 := "5e23798a74dd089f87c8b7ba89bb785bd24790ec"
	sha256 := "b2c364c0225612a410e8d18d16a3674758291a8cc2c26bf395969c1c6595a9da"
	var testCases = []struct {
		name    string
		sha     string
		hex     bool
		nonZero bool
		zero    bool
	}{
		{"SHA-1", sha1, true, true, false},
		{"SHA-256", sha256, true, true, false},
		{"SHA-1 upper case", strings.ToUpper(sha1), true, true, false},
		{"SHA-256 upper case", strings.ToUpper(sha256), true, true, false},
		{"SHA-256 with spaces around", " " + sha256 + "\n", false, true, false},
		{"SHA-1 with spaces around", "\t" + sha1 + " ", false, true, false},
		{"zero SHA-1", strings.Repeat("0", 40), true, false, true},
		{"zero SHA-256", strings.Repeat("0", 64), true, false, true},
		{"empty", "", false, false, true},
		{"spaces", "  ", false, false, true},
		{"39 characters", sha1[:39], false, false, false},
		{"41 characters", sha1 + "a", false, false, false},
		{"63 characters", sha256[:63], false, false, false},
		{"65 characters", sha256 + "a", false, false, false},
		{"abbreviated", sha256[:12], false, false, false},
		{"not hex, 40", strings.Repeat("g", 40), false, false, false},
		{"not hex, 64", sha256[:63] + "x", false, false, false},
		{"two ids", sha1 + " " + sha1, false, false, false},
	}
	for index, test := range testCases {
		if got := isValidHexSHA(test.sha); got != test.hex {
			t.Errorf("test number %d (%s): isValidHexSHA: expected %v, got %v", index+1, test.name, test.hex, got)
		}
		if got := isValidNonZeroSHA(test.sha); got != test.nonZero {
			t.Errorf("test number %d (%s): isValidNonZeroSHA: expected %v, got %v", index+1, test.name, test.nonZero, got)
		}
		if got := isZeroSHA(test.sha); got != test.zero {
			t.Errorf("test number %d (%s): isZeroSHA: expected %v, got %v", index+1, test.name, test.zero, got)
		}
	}
	if got := normalizeSHA(" " + strings.ToUpper(sha256) + "\n"); got != sha256 {
		t.Errorf("normalizeSHA: expected %q, got %q", sha256, got)
	}
}
