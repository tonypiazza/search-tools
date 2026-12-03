package signing

import (
	"crypto/ed25519"
	"crypto/x509"
	_ "embed"
	"encoding/pem"
	"fmt"
)

//go:embed keys/v1-2026.pub.pem
var v1_2026PublicKeyPEM []byte

// publicKeys is the registry of known public keys indexed by key ID.
// Used by cluster-recommend and the Aiven receiving endpoint to verify signatures.
// New key versions are added here when keys are rotated.
var publicKeys = map[string]ed25519.PublicKey{}

func init() {
	key, err := ParsePublicKeyPEM(v1_2026PublicKeyPEM)
	if err != nil {
		panic(fmt.Sprintf("embedded public key v1-2026: %v", err))
	}
	RegisterPublicKey("v1-2026", key)
}

// RegisterPublicKey adds a public key to the verification registry.
func RegisterPublicKey(keyID string, key ed25519.PublicKey) {
	publicKeys[keyID] = key
}

// GetPublicKey retrieves a public key by its key ID.
// Returns nil if the key ID is unknown or revoked.
func GetPublicKey(keyID string) ed25519.PublicKey {
	return publicKeys[keyID]
}

// ParsePublicKeyPEM decodes a PEM-encoded PKIX Ed25519 public key, as written by
// 'openssl pkey -pubout'.
func ParsePublicKeyPEM(data []byte) (ed25519.PublicKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("no PEM block found")
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	edKey, ok := key.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("not an Ed25519 public key")
	}
	return edKey, nil
}

// ParsePrivateKeyPEM decodes a PEM-encoded PKCS#8 Ed25519 private key, as written by
// 'openssl genpkey -algorithm ed25519'.
func ParsePrivateKeyPEM(data []byte) (ed25519.PrivateKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("no PEM block found")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	edKey, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("not an Ed25519 private key")
	}
	return edKey, nil
}

// VerifyByKeyID verifies a signed profile using the key ID specified in its integrity block.
// Looks up the public key from the registry automatically.
func VerifyByKeyID(signed *SignedProfile) error {
	pubKey := GetPublicKey(signed.Integrity.KeyID)
	if pubKey == nil {
		return &UnknownKeyError{KeyID: signed.Integrity.KeyID}
	}
	return Verify(signed, pubKey)
}

// UnknownKeyError is returned when a signature references a key ID not in the registry.
type UnknownKeyError struct {
	KeyID string
}

func (e *UnknownKeyError) Error() string {
	return "unknown or revoked key ID: " + e.KeyID
}
