// Package signing provides Ed25519 digital signature generation and verification
// for cluster profile integrity. The private key is embedded in the cluster-assess
// binary at build time. The corresponding public key is used by cluster-recommend
// and the Aiven receiving endpoint to verify profiles haven't been tampered with.
package signing

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// Integrity contains the signature metadata for a signed profile.
type Integrity struct {
	Algorithm   string `json:"algorithm"`
	KeyID       string `json:"key_id"`
	Signature   string `json:"signature"`
	SignedAt    string `json:"signed_at"`
	ToolVersion string `json:"tool_version"`
	ToolBuild   string `json:"tool_build"`
}

// SignedProfile wraps a profile with its integrity signature.
type SignedProfile struct {
	Profile   json.RawMessage `json:"profile"`
	Integrity Integrity       `json:"integrity"`
}

// Build-time variables injected via ldflags.
var (
	Version  = "dev"
	Build    = "unknown"
	KeyID    = "v1-2026"
)

// privateKey is the Ed25519 private key embedded at build time.
// In production, this is injected via go:embed or ldflags from a secure build system.
// This placeholder is replaced during the release build process.
var privateKey ed25519.PrivateKey

// SetPrivateKey sets the signing key. Called during initialization from an
// embedded resource that is populated at build time.
func SetPrivateKey(key ed25519.PrivateKey) {
	privateKey = key
}

// Sign takes a serialized profile JSON and produces a SignedProfile.
func Sign(profileJSON []byte) (*SignedProfile, error) {
	if privateKey == nil {
		return nil, fmt.Errorf("signing key not initialized")
	}

	signature := ed25519.Sign(privateKey, profileJSON)

	return &SignedProfile{
		Profile: profileJSON,
		Integrity: Integrity{
			Algorithm:   "ed25519",
			KeyID:       KeyID,
			Signature:   base64.StdEncoding.EncodeToString(signature),
			SignedAt:    time.Now().UTC().Format(time.RFC3339),
			ToolVersion: Version,
			ToolBuild:   Build,
		},
	}, nil
}

// Verify checks the signature of a SignedProfile against a public key.
// Returns nil if valid, error if invalid or malformed.
func Verify(signed *SignedProfile, publicKey ed25519.PublicKey) error {
	sigBytes, err := base64.StdEncoding.DecodeString(signed.Integrity.Signature)
	if err != nil {
		return fmt.Errorf("invalid signature encoding: %w", err)
	}

	if !ed25519.Verify(publicKey, signed.Profile, sigBytes) {
		return fmt.Errorf("signature verification failed")
	}

	return nil
}

// VerifyWithTimestamp checks signature validity and ensures the profile was signed
// within the given maximum age. Returns nil if valid.
func VerifyWithTimestamp(signed *SignedProfile, publicKey ed25519.PublicKey, maxAge time.Duration) error {
	if err := Verify(signed, publicKey); err != nil {
		return err
	}

	signedAt, err := time.Parse(time.RFC3339, signed.Integrity.SignedAt)
	if err != nil {
		return fmt.Errorf("invalid signed_at timestamp: %w", err)
	}

	if time.Since(signedAt) > maxAge {
		return fmt.Errorf("profile signature expired: signed at %s, max age %s", signed.Integrity.SignedAt, maxAge)
	}

	return nil
}
