package storage

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/auth"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// Credentials across a restore (PROTOCOL §17.15).
//
// The server issues self-checking credentials (auth.Claims): their MAC key
// mixes the receipt key their claims name with credential.key, 32 random
// bytes in the data directory, outside the database, every backup and the
// key bundle. A credential the database does not hold (its row lost by a
// rollback) is re-established at its first use when its claims show that no
// access removal could have ended it: its MAC verifies under the current
// credential.key, a web session's claims have not expired, its auth revision
// is at or above the server's credential floor and its account's, its hash
// is not in ended_credentials, and its account, login and installation still
// accept it. Every deletion of a credential records its hash in
// ended_credentials with its cause; a transition that deletes every
// credential writes a new credential.key first, so none of them can come
// back.

// WebSessionLifetime is a web session's lifetime from its issue (PROTOCOL
// §5.2): its claims' expires_at.
const WebSessionLifetime = 30 * 24 * time.Hour

// credentialKeyName is the data directory's credential key file.
const credentialKeyName = "credential.key"

// server_meta keys: the credential floor and when the transition that set
// it ran.
const (
	metaCredentialFloor   = "credential_floor"
	metaCredentialFloorAt = "credential_floor_at"
)

// hashedNoncePrefix marks an installation whose identity a re-established
// credential made: its instance nonce is known only by its SHA-256, the
// claims' form, until the device presents the nonce itself.
const hashedNoncePrefix = "sha256:"

// ---- credential.key

// readCredentialKey reads credential.key (exists false when missing).
func readCredentialKey(dir string) (key []byte, exists bool, err error) {
	data, err := private.ReadFile(filepath.Join(dir, credentialKeyName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if len(data) != 32 {
		return nil, true, fmt.Errorf("%w: %s is damaged", ErrKeysMismatch, credentialKeyName)
	}
	return data, true, nil
}

// writeCredentialKey writes a new credential.key (atomic rename and fsync)
// and returns it.
func writeCredentialKey(dir string) ([]byte, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	if err := private.WriteFile(filepath.Join(dir, credentialKeyName), key); err != nil {
		return nil, fmt.Errorf("storage: writing %s: %w", credentialKeyName, err)
	}
	return key, nil
}

// loadCredentialKey is the startup step for credential.key: a start that
// finds none writes one before anything is issued, so from then on only the
// credentials the database holds work.
func (s *Store) loadCredentialKey() error {
	key, exists, err := readCredentialKey(s.dir)
	if err != nil {
		return err
	}
	if !exists {
		if key, err = writeCredentialKey(s.dir); err != nil {
			return err
		}
	}
	s.credKey.Store(&key)
	return nil
}

// rotateCredentialKey replaces credential.key: no credential issued before
// can verify again.
func (s *Store) rotateCredentialKey() error {
	key, err := writeCredentialKey(s.dir)
	if err != nil {
		return err
	}
	s.credKey.Store(&key)
	return nil
}

// credentialMACKey is the MAC key of credentials whose claims name keyID,
// nil when there is none.
func (s *Store) credentialMACKey(keyID string) []byte {
	ck := s.credKey.Load()
	if ck == nil {
		return nil
	}
	for _, k := range s.receiptKeys {
		if k.ID == keyID {
			return auth.MACKey(k.Secret, *ck)
		}
	}
	return nil
}

// ---- issuing

// IssuedCredential is a credential IssueCredential issues: its secret and
// hash are set when the transaction commits (Store.Write returns).
type IssuedCredential struct {
	Secret string
	Hash   []byte
	Claims auth.Claims
}

type pendingIssue struct {
	account, kind, install string
	expiresAt              *int64
	out                    *IssuedCredential
}

// IssueCredential issues a credential of kind bound to installID ("" for a
// browser's unbound session; expiresAt nil for a device token). Its row is
// written last in the transaction, after an auth revision this transaction
// raises, so its claims carry the revision the transaction commits with,
// its login's credentials version and its installation's nonce hash.
func (a *AccountTx) IssueCredential(kind, installID string, expiresAt *int64) *IssuedCredential {
	out := &IssuedCredential{}
	a.w.issues = append(a.w.issues, pendingIssue{account: a.id, kind: kind, install: installID, expiresAt: expiresAt, out: out})
	return out
}

// issueCredentials writes the transaction's issued credentials, just before
// its commit.
func (w *WriteTx) issueCredentials() error {
	if len(w.issues) == 0 {
		return nil
	}
	s := w.store
	if len(s.receiptKeys) == 0 || s.credKey.Load() == nil {
		return errors.New("storage: credentials are issued only by the server's data directory")
	}
	revision, err := w.authRevision()
	if err != nil {
		return err
	}
	keyID := s.receiptKeys[0].ID
	key := s.credentialMACKey(keyID)
	for _, p := range w.issues {
		login, err := loginByAccount(w.ctx, w.tx, p.account)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		c := auth.Claims{V: 1, Kind: p.kind, AccountID: p.account, CredentialsVersion: login.CredentialsVersion, AuthRevision: revision,
			IssuedAt: w.nowMillis(), ExpiresAt: p.expiresAt, KeyID: keyID, Random: auth.NewRandom()}
		if p.install != "" {
			inst, err := w.Account(p.account).Installation(p.install)
			if err != nil {
				return err
			}
			id, nonce := p.install, NonceHash(inst.InstanceNonce)
			c.InstallID, c.NonceSHA256 = &id, &nonce
		}
		secret, hash, err := auth.IssueClaims(c, key)
		if err != nil {
			return err
		}
		if err := w.Account(p.account).InsertCredential(hash, p.kind, p.install, p.expiresAt); err != nil {
			return err
		}
		*p.out = IssuedCredential{Secret: secret, Hash: hash, Claims: c}
	}
	return nil
}

// authRevision reads the database's auth revision.
func (w *WriteTx) authRevision() (int64, error) {
	v, ok, err := getMeta(w.ctx, w.tx, metaAuthRevision)
	if err != nil || !ok {
		return 0, err
	}
	return strconv.ParseInt(v, 10, 64)
}

// ---- ended credentials

// endedRef is one ended credential as the access-removal journal names it.
type endedRef struct {
	Hash      string `json:"hash"` // lowercase hex
	Kind      string `json:"kind"`
	Install   string `json:"install,omitempty"`
	ExpiresAt *int64 `json:"expires_at,omitempty"`
}

// endCredentials deletes the credentials where selects (a condition on
// auth_tokens), recording each in ended_credentials with cause, and returns
// them. A web session's ended row whose expiry has passed is dropped while
// the account's rows are written.
func (w *WriteTx) endCredentials(cause, where string, args ...any) ([]endedRef, error) {
	rows, err := w.tx.QueryContext(w.ctx, `DELETE FROM auth_tokens WHERE `+where+` RETURNING token_hash, account_id, kind, install_id, expires_at`, args...)
	if err != nil {
		return nil, err
	}
	type ended struct {
		hash          []byte
		account, kind string
		install       sql.NullString
		expires       sql.NullInt64
	}
	var all []ended
	for rows.Next() {
		var e ended
		if err := rows.Scan(&e.hash, &e.account, &e.kind, &e.install, &e.expires); err != nil {
			rows.Close()
			return nil, err
		}
		all = append(all, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	now := w.nowMillis()
	accounts := map[string]bool{}
	var out []endedRef
	for _, e := range all {
		var expires *int64
		if e.expires.Valid {
			expires = &e.expires.Int64
		}
		if err := w.recordEnded(e.hash, e.account, e.kind, e.install.String, expires, now, cause); err != nil {
			return nil, err
		}
		accounts[e.account] = true
		out = append(out, endedRef{Hash: hex.EncodeToString(e.hash), Kind: e.kind, Install: e.install.String, ExpiresAt: expires})
	}
	for a := range accounts {
		if _, err := w.tx.ExecContext(w.ctx, `DELETE FROM ended_credentials WHERE account_id = ? AND expires_at IS NOT NULL AND expires_at < ?`, a, now); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// recordEnded records one ended credential of an account the database
// holds; a hash already recorded keeps its first cause.
func (w *WriteTx) recordEnded(hash []byte, account, kind, install string, expiresAt *int64, at int64, cause string) error {
	_, err := w.tx.ExecContext(w.ctx, `INSERT INTO ended_credentials (token_hash, account_id, kind, install_id, expires_at, ended_at, cause)
		SELECT ?, ?, ?, NULLIF(?, ''), ?, ?, ? WHERE EXISTS (SELECT 1 FROM accounts WHERE account_id = ?)
		ON CONFLICT (token_hash) DO NOTHING`, hash, account, kind, install, expiresAt, at, cause, account)
	return err
}

// EndedCredential is an ended_credentials row.
type EndedCredential struct {
	Hash      []byte
	AccountID string
	Kind      string
	InstallID string
	ExpiresAt *int64
	EndedAt   int64
	Cause     string
}

// EndedCredentials lists the ended credentials recorded for the account.
func (r *ReadTx) EndedCredentials(accountID string) ([]EndedCredential, error) {
	rows, err := r.tx.QueryContext(r.ctx, `SELECT token_hash, account_id, kind, COALESCE(install_id, ''), expires_at, ended_at, cause
		FROM ended_credentials WHERE account_id = ? ORDER BY ended_at, token_hash`, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EndedCredential
	for rows.Next() {
		var e EndedCredential
		var exp sql.NullInt64
		if err := rows.Scan(&e.Hash, &e.AccountID, &e.Kind, &e.InstallID, &exp, &e.EndedAt, &e.Cause); err != nil {
			return nil, err
		}
		if exp.Valid {
			e.ExpiresAt = &exp.Int64
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ---- nonces

// NonceHash is the claims' form of an installation's stored instance nonce
// (lowercase hex SHA-256).
func NonceHash(stored string) string {
	if h, ok := strings.CutPrefix(stored, hashedNoncePrefix); ok {
		return h
	}
	return auth.NonceSHA256(stored)
}

// SameNonce reports whether a presented instance nonce is the installation's.
func SameNonce(stored, presented string) bool {
	return NonceHash(stored) == auth.NonceSHA256(presented)
}

// IdentityOnly reports an installation a re-established credential made
// (PROTOCOL §17.15): its ID, nonce hash and kind are known, and nothing the
// device reports at registration.
func (i Installation) IdentityOnly() bool {
	return strings.HasPrefix(i.InstanceNonce, hashedNoncePrefix)
}

// CompleteInstallation gives an identity-only installation what its device
// reports when it registers it: its nonce, platform, name, version and
// capabilities.
func (a *AccountTx) CompleteInstallation(i Installation) error {
	return a.execOne(`UPDATE installations SET instance_nonce = ?, platform = ?, name = ?, app_version = ?, capabilities = ?
		WHERE account_id = ? AND install_id = ? AND instance_nonce = ?`,
		i.InstanceNonce, i.Platform, i.Name, i.AppVersion, i.Capabilities, a.id, i.InstallID, hashedNoncePrefix+auth.NonceSHA256(i.InstanceNonce))
}

// ---- floors

func (w *WriteTx) credentialFloor(accountID string) (int64, error) {
	var floor int64
	if v, ok, err := getMeta(w.ctx, w.tx, metaCredentialFloor); err != nil {
		return 0, err
	} else if ok {
		if floor, err = strconv.ParseInt(v, 10, 64); err != nil {
			return 0, fmt.Errorf("%w: credential floor %q", ErrIntegrity, v)
		}
	}
	var account int64
	err := w.tx.QueryRowContext(w.ctx, `SELECT floor FROM credential_floors WHERE account_id = ?`, accountID).Scan(&account)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	return max(floor, account), nil
}

func (w *WriteTx) setCredentialFloor(floor int64) error {
	if err := setMeta(w.ctx, w.tx, metaCredentialFloor, strconv.FormatInt(floor, 10)); err != nil {
		return err
	}
	return setMeta(w.ctx, w.tx, metaCredentialFloorAt, strconv.FormatInt(w.nowMillis(), 10))
}

func (w *WriteTx) raiseAccountFloor(accountID string, floor int64) error {
	_, err := w.tx.ExecContext(w.ctx, `INSERT INTO credential_floors (account_id, floor) SELECT ?, ? WHERE EXISTS (SELECT 1 FROM accounts WHERE account_id = ?)
		ON CONFLICT (account_id) DO UPDATE SET floor = max(floor, excluded.floor)`, accountID, floor, accountID)
	return err
}

// ---- re-establishment

// Reestablish re-establishes a self-checking credential the database does
// not hold, in this transaction, when its checks pass (PROTOCOL §17.15),
// and returns it as CredentialByHash does. Anything else is ErrNotFound, as
// for an unknown credential. A credential the database holds is returned
// as it is.
func (w *WriteTx) Reestablish(secret string) (Credential, error) {
	hash := auth.HashCredential(secret)
	if c, err := credentialByHash(w.ctx, w.tx, hash); !errors.Is(err, ErrNotFound) {
		return c, err
	}
	ok, err := w.reestablishable(secret, hash)
	if err != nil || !ok {
		if err == nil {
			err = ErrNotFound
		}
		return Credential{}, err
	}
	return credentialByHash(w.ctx, w.tx, hash)
}

func (w *WriteTx) reestablishable(secret string, hash []byte) (bool, error) {
	s := w.store
	c, err := auth.Verify(secret, s.credentialMACKey)
	if err != nil {
		return false, nil
	}
	now := w.nowMillis()
	if c.ExpiresAt != nil && now >= *c.ExpiresAt {
		return false, nil
	}
	revision, err := w.authRevision()
	if err != nil {
		return false, err
	}
	floor, err := w.credentialFloor(c.AccountID)
	if err != nil {
		return false, err
	}
	// Issued before the last access removal it could not have survived, or
	// claiming a revision this database never reached.
	if c.AuthRevision < floor || c.AuthRevision > revision {
		return false, nil
	}
	var ended int
	if err := w.tx.QueryRowContext(w.ctx, `SELECT COUNT(*) FROM ended_credentials WHERE token_hash = ?`, hash).Scan(&ended); err != nil || ended > 0 {
		return false, err
	}
	login, err := loginByAccount(w.ctx, w.tx, c.AccountID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if login.State != "active" || login.CredentialsVersion != c.CredentialsVersion {
		return false, nil
	}
	acct := w.Account(c.AccountID)
	install := ""
	if c.InstallID != nil {
		install = *c.InstallID
		inst, err := acct.Installation(install)
		switch {
		case errors.Is(err, ErrNotFound):
			platform := "ios"
			if c.Kind == "web" {
				platform = "web"
			}
			if _, err := w.tx.ExecContext(w.ctx, `INSERT INTO installations (account_id, install_id, instance_nonce, name, platform, app_version, capabilities,
					created_at, last_seen_at) VALUES (?, ?, ?, '', ?, '', '[]', ?, ?)`,
				c.AccountID, install, hashedNoncePrefix+*c.NonceSHA256, platform, c.IssuedAt, now); err != nil {
				return false, err
			}
		case err != nil:
			return false, err
		case NonceHash(inst.InstanceNonce) != *c.NonceSHA256 || inst.RevokedAt != nil || inst.SupersededBy != "":
			return false, nil
		}
	}
	_, err = w.tx.ExecContext(w.ctx, `INSERT INTO auth_tokens (token_hash, kind, account_id, install_id, created_at, last_used_at, expires_at)
		VALUES (?, ?, ?, NULLIF(?, ''), ?, ?, ?)`, hash, c.Kind, c.AccountID, install, c.IssuedAt, now, c.ExpiresAt)
	return err == nil, err
}

// claimsMatch reports whether a held self-checking credential's claims
// agree with its row and login: the account, the kind and the login's
// credentials version (PROTOCOL §17.15). A random (ntp1_) credential has no
// claims and always matches.
func claimsMatch(secret string, c Credential) bool {
	if !strings.HasPrefix(secret, auth.ClaimsPrefix) {
		return true
	}
	claims, err := auth.ParseClaims(secret)
	if err != nil {
		return false
	}
	return claims.AccountID == c.AccountID && claims.Kind == c.Kind && claims.CredentialsVersion == c.LoginVersion
}
