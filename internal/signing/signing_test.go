package signing

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate key: %v", err)
	}

	SetPrivateKey(priv)

	payload := []byte(`{"cluster_name":"test","version":"8.12.1"}`)

	signed, err := Sign(payload)
	if err != nil {
		t.Fatalf("Sign failed: %v", err)
	}

	if signed.Integrity.Algorithm != "ed25519" {
		t.Errorf("expected algorithm=ed25519, got %s", signed.Integrity.Algorithm)
	}
	if signed.Integrity.KeyID != KeyID {
		t.Errorf("expected key_id=%s, got %s", KeyID, signed.Integrity.KeyID)
	}
	if string(signed.Profile) != string(payload) {
		t.Error("profile content mismatch")
	}

	// Verify with correct key
	if err := Verify(signed, pub); err != nil {
		t.Errorf("Verify failed with correct key: %v", err)
	}
}

func TestVerify_WrongKey(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	otherPub, _, _ := ed25519.GenerateKey(rand.Reader)

	SetPrivateKey(priv)

	signed, _ := Sign([]byte(`{"test":true}`))

	if err := Verify(signed, otherPub); err == nil {
		t.Fatal("expected verification to fail with wrong key")
	}
}

func TestVerify_TamperedProfile(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	SetPrivateKey(priv)

	signed, _ := Sign([]byte(`{"original":true}`))

	// Tamper with the profile
	signed.Profile = []byte(`{"tampered":true}`)

	if err := Verify(signed, pub); err == nil {
		t.Fatal("expected verification to fail with tampered profile")
	}
}

func TestSign_NilKey(t *testing.T) {
	SetPrivateKey(nil)

	_, err := Sign([]byte(`{}`))
	if err == nil {
		t.Fatal("expected error when signing key is nil")
	}
}

func TestVerifyWithTimestamp_Valid(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	SetPrivateKey(priv)

	signed, _ := Sign([]byte(`{"test":true}`))

	err := VerifyWithTimestamp(signed, pub, 1*time.Hour)
	if err != nil {
		t.Errorf("expected valid within 1h, got: %v", err)
	}
}

func TestVerifyWithTimestamp_Expired(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	SetPrivateKey(priv)

	signed, _ := Sign([]byte(`{"test":true}`))
	// Set signed_at to 2 hours ago
	signed.Integrity.SignedAt = time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339)

	err := VerifyWithTimestamp(signed, pub, 1*time.Hour)
	if err == nil {
		t.Fatal("expected expiry error")
	}
}
