package signing

import (
	"crypto/ed25519"
	_ "embed"
)

// publicKeys is the registry of known public keys indexed by key ID.
// Used by cluster-recommend and the Aiven receiving endpoint to verify signatures.
// New key versions are added here when keys are rotated.
var publicKeys = map[string]ed25519.PublicKey{}

// RegisterPublicKey adds a public key to the verification registry.
func RegisterPublicKey(keyID string, key ed25519.PublicKey) {
	publicKeys[keyID] = key
}

// GetPublicKey retrieves a public key by its key ID.
// Returns nil if the key ID is unknown or revoked.
func GetPublicKey(keyID string) ed25519.PublicKey {
	return publicKeys[keyID]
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
