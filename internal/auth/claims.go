package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// Self-checking credentials (PROTOCOL §17.15): ntp2_<claims>.<mac>, where
// claims is base64url (no padding) of the canonical JSON of Claims and mac is
// base64url of HMAC-SHA256(key, "nottennapod credential\0" ‖ claims), claims
// being that base64url text. A restore can check such a credential without
// its row, and re-establish it.

// ClaimsPrefix marks a self-checking credential.
const ClaimsPrefix = "ntp2_"

// maxClaimsToken bounds a self-checking credential's length (its claims are
// about 400 bytes).
const maxClaimsToken = 2048

// macLabel is the MAC's and the MAC key's domain separation.
const macLabel = "nottennapod credential\x00"

// Claims are what a self-checking credential says about itself. Times are
// Unix milliseconds.
type Claims struct {
	V                  int     `json:"v"`
	Kind               string  `json:"kind"` // "device" or "web"
	AccountID          string  `json:"account_id"`
	InstallID          *string `json:"install_id"`
	NonceSHA256        *string `json:"nonce_sha256"`
	CredentialsVersion int64   `json:"credentials_version"`
	AuthRevision       int64   `json:"auth_revision"`
	IssuedAt           int64   `json:"issued_at"`
	ExpiresAt          *int64  `json:"expires_at"`
	KeyID              string  `json:"key_id"`
	Random             string  `json:"random"`
}

// MACKey derives the credential MAC key from a receipt key and the data
// directory's credential.key: HMAC-SHA256(receiptKey, label ‖ credentialKey).
func MACKey(receiptKey, credentialKey []byte) []byte {
	m := hmac.New(sha256.New, receiptKey)
	m.Write([]byte(macLabel))
	m.Write(credentialKey)
	return m.Sum(nil)
}

func claimsMAC(key []byte, claims string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(macLabel))
	m.Write([]byte(claims))
	return m.Sum(nil)
}

// NewRandom returns 32 random bytes in base64url, a credential's random member.
func NewRandom() string {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// IssueClaims returns the self-checking credential for c under key (from
// MACKey) and the hash to store.
func IssueClaims(c Claims, key []byte) (secret string, hash []byte, err error) {
	obj := map[string]any{
		"v": int64(c.V), "kind": c.Kind, "account_id": c.AccountID,
		"install_id": nil, "nonce_sha256": nil, "expires_at": nil,
		"credentials_version": c.CredentialsVersion, "auth_revision": c.AuthRevision, "issued_at": c.IssuedAt,
		"key_id": c.KeyID, "random": c.Random,
	}
	if c.InstallID != nil {
		obj["install_id"] = *c.InstallID
	}
	if c.NonceSHA256 != nil {
		obj["nonce_sha256"] = *c.NonceSHA256
	}
	if c.ExpiresAt != nil {
		obj["expires_at"] = *c.ExpiresAt
	}
	canonical, err := contract.Canonical(obj)
	if err != nil {
		return "", nil, err
	}
	claims := base64.RawURLEncoding.EncodeToString(canonical)
	secret = ClaimsPrefix + claims + "." + base64.RawURLEncoding.EncodeToString(claimsMAC(key, claims))
	return secret, HashCredential(secret), nil
}

// ErrNotClaims reports a credential that is not a well-formed self-checking one.
var ErrNotClaims = errors.New("auth: not a self-checking credential")

// ParseClaims reads a self-checking credential's claims without checking
// its MAC (a held credential is checked by its row; Verify checks the MAC).
func ParseClaims(secret string) (Claims, error) {
	c, _, _, err := split(secret)
	return c, err
}

// Verify checks a self-checking credential's MAC with the key keyFor gives
// for its key ID (nil: unknown) and returns its claims.
func Verify(secret string, keyFor func(keyID string) []byte) (Claims, error) {
	c, claims, mac, err := split(secret)
	if err != nil {
		return Claims{}, err
	}
	key := keyFor(c.KeyID)
	if key == nil || !hmac.Equal(mac, claimsMAC(key, claims)) {
		return Claims{}, ErrNotClaims
	}
	return c, nil
}

func split(secret string) (Claims, string, []byte, error) {
	rest, ok := strings.CutPrefix(secret, ClaimsPrefix)
	if !ok || len(secret) > maxClaimsToken {
		return Claims{}, "", nil, ErrNotClaims
	}
	claims, macText, ok := strings.Cut(rest, ".")
	if !ok || claims == "" {
		return Claims{}, "", nil, ErrNotClaims
	}
	enc := base64.RawURLEncoding.Strict()
	mac, err := enc.DecodeString(macText)
	if err != nil || len(mac) != sha256.Size {
		return Claims{}, "", nil, ErrNotClaims
	}
	raw, err := enc.DecodeString(claims)
	if err != nil {
		return Claims{}, "", nil, ErrNotClaims
	}
	var c Claims
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil || dec.More() {
		return Claims{}, "", nil, ErrNotClaims
	}
	if canonical, err := contract.Canonical(mustDecode(raw)); err != nil || string(canonical) != string(raw) {
		return Claims{}, "", nil, ErrNotClaims
	}
	if c.V != 1 || (c.Kind != "device" && c.Kind != "web") || c.AccountID == "" || c.KeyID == "" ||
		(c.InstallID == nil) != (c.NonceSHA256 == nil) || (c.Kind == "web") != (c.ExpiresAt != nil) ||
		(c.Kind == "device" && c.InstallID == nil) {
		return Claims{}, "", nil, ErrNotClaims
	}
	return c, claims, mac, nil
}

// mustDecode decodes canonical JSON into contract values (nil on failure,
// which Canonical then refuses to match).
func mustDecode(raw []byte) any {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return struct{}{}
	}
	return v
}

// NonceSHA256 is the claims' form of an installation's instance nonce:
// lowercase hex SHA-256 of its UTF-8 text.
func NonceSHA256(nonce string) string {
	sum := sha256.Sum256([]byte(nonce))
	const hexdigits = "0123456789abcdef"
	out := make([]byte, 64)
	for i, b := range sum {
		out[2*i], out[2*i+1] = hexdigits[b>>4], hexdigits[b&15]
	}
	return string(out)
}
