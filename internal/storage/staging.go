package storage

import (
	"context"
	"os"
	"path/filepath"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
)

// The data directory's folder of staged derivations (stage.go), and a copy
// of the whole database opened as a staging store (StageCopy: tools and
// tests that derive in a copy, never published back).

// rebuildStagingDir is the data directory's folder of staged derivations; a
// start removes what a stopped one left.
const rebuildStagingDir = "rebuild-staging"

// RebuildStagingDir is an account's staged-derivation folder.
func (s *Store) RebuildStagingDir(accountID string) string {
	return filepath.Join(s.dir, rebuildStagingDir, accountID)
}

// StageCopy copies one read snapshot of the database into dir and opens it
// as a staging database that signs with this server's identity and keys
// (OpenStaging). The caller closes it and removes dir.
func (s *Store) StageCopy(ctx context.Context, dir string) (*Store, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := private.RealDir(dir); err != nil {
		return nil, err
	}
	if err := s.copyInto(ctx, filepath.Join(dir, databaseName)); err != nil {
		return nil, err
	}
	id, err := s.ServerID(ctx)
	if err != nil {
		return nil, err
	}
	return OpenStaging(ctx, dir, id, s.receiptKeys, WithClock(s.now))
}

// Head reads an account's log head.
func (s *Store) Head(ctx context.Context, accountID string) (Head, error) {
	var h Head
	err := s.Read(ctx, func(r *ReadTx) error {
		var err error
		h, err = r.Account(accountID).Head()
		return err
	})
	return h, err
}

// RebuildCost estimates a rebuild of the account (AccountTx.RebuildCost)
// in a read snapshot.
func (s *Store) RebuildCost(ctx context.Context, accountID string) (entries, concentration int64, err error) {
	err = s.Read(ctx, func(r *ReadTx) error {
		entries, concentration, err = rebuildCost(ctx, r.tx, accountID)
		return err
	})
	return entries, concentration, err
}
