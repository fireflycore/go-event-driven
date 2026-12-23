package dbtext

import (
	"strings"
	"testing"
)

func TestErrorSummary(t *testing.T) {
	exact := strings.Repeat("a", maxErrorBytes-3) + "错"
	for _, tc := range []struct{ input, want string }{
		{"", ""},
		{exact, exact},
		{exact + "a", exact},
		{"a" + exact, "a" + strings.Repeat("a", maxErrorBytes-3)},
		{"bad\x00\xfftext", "bad?text"},
	} {
		if got := ErrorSummary(tc.input); got != tc.want {
			t.Errorf("ErrorSummary produced %q, want %q", got, tc.want)
		}
	}
}
