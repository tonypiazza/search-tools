package discover

import (
	"testing"
)

func TestParseMajorVersion(t *testing.T) {
	tests := []struct {
		input string
		want  int
	}{
		{"8.12.1", 8},
		{"7.17.9", 7},
		{"8.0.0", 8},
		{"6.8.23", 6},
		{"", 0},
	}
	for _, tc := range tests {
		got := parseMajorVersion(tc.input)
		if got != tc.want {
			t.Errorf("parseMajorVersion(%q) = %d, want %d", tc.input, got, tc.want)
		}
	}
}
