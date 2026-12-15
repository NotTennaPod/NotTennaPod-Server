package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"strings"
)

// TokenPrefix marks the random credentials (device tokens and web sessions)
// earlier servers issued: ntp1_ and 43 base64url characters. This server
// issues self-checking ones (ClaimsPrefix) and accepts both.
const TokenPrefix = "ntp1_"

// HashCredential returns SHA-256 of a credential (a fast hash suffices for a
// 256-bit random secret).
func HashCredential(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

// WellFormed reports whether s looks like a credential of either form
// (cheap pre-check).
func WellFormed(s string) bool {
	if strings.HasPrefix(s, ClaimsPrefix) {
		_, err := ParseClaims(s)
		return err == nil
	}
	if !strings.HasPrefix(s, TokenPrefix) || len(s) != len(TokenPrefix)+43 {
		return false
	}
	_, err := base64.RawURLEncoding.Strict().DecodeString(s[len(TokenPrefix):])
	return err == nil
}

// SetupCodeAlphabet avoids look-alike characters.
const SetupCodeAlphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"

// NewSetupCode returns a random 10-character setup code.
func NewSetupCode() string {
	var b [10]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	out := make([]byte, len(b))
	for i, v := range b {
		out[i] = SetupCodeAlphabet[int(v)%len(SetupCodeAlphabet)]
	}
	return string(out)
}
