package handles

import "testing"

func TestParseValidGCIDHeader(t *testing.T) {
	valid := "0123456789ABCDEF0123456789abcdef01234567"
	if got := parseValidGCIDHeader("  " + valid + "  "); got != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("parseValidGCIDHeader(valid) = %q", got)
	}
	for _, invalid := range []string{"", "short", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", valid + "00"} {
		if got := parseValidGCIDHeader(invalid); got != "" {
			t.Fatalf("parseValidGCIDHeader(%q) = %q, want empty", invalid, got)
		}
	}
}
