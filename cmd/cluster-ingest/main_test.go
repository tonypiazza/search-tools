package main

import "testing"

func TestValidateValidationFlag(t *testing.T) {
	cases := []struct {
		name       string
		value      string
		streamMode bool
		wantErr    bool
	}{
		{"empty ok local", "", false, false},
		{"empty ok stream", "", true, false},
		{"md5 ok stream", "md5", true, false},
		{"crc32c ok stream", "crc32c", true, false},
		{"md5 rejected local", "md5", false, true},
		{"unknown value", "sha1", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateValidationFlag(tc.value, tc.streamMode)
			if tc.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}
