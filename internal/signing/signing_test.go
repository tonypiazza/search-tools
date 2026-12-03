package signing

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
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

func TestVerify_IndentedFile(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	SetPrivateKey(priv)

	// Built with json.Marshal, as cluster-assess does, so HTML characters are already escaped.
	payload, _ := json.Marshal(map[string]any{"cluster_name": "test", "nodes": map[string]int{"total": 3}, "note": "a<b"})
	signed, _ := Sign(payload)

	// cluster-assess writes the signed profile indented, which re-indents the profile.
	data, err := json.MarshalIndent(signed, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent failed: %v", err)
	}
	var read SignedProfile
	if err := json.Unmarshal(data, &read); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	if err := Verify(&read, pub); err != nil {
		t.Errorf("Verify failed after indented round trip: %v", err)
	}
}

func TestEmbeddedPublicKeyRegistered(t *testing.T) {
	if GetPublicKey("v1-2026") == nil {
		t.Fatal("expected embedded v1-2026 public key to be registered")
	}
}

func TestLoadSigningKey_DevFallback(t *testing.T) {
	origKeyID := KeyID
	defer func() { KeyID = origKeyID }()

	ephemeral, err := LoadSigningKey()
	if err != nil {
		t.Fatalf("LoadSigningKey failed: %v", err)
	}
	if !ephemeral || KeyID != DevKeyID {
		t.Errorf("expected ephemeral key under %q, got ephemeral=%v key_id=%q", DevKeyID, ephemeral, KeyID)
	}
}
