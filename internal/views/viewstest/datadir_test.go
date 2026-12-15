package viewstest_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

func TestNewDataDirHasItsOwnIdentity(t *testing.T) {
	ctx := context.Background()
	identity := func() (string, storage.ReceiptKey) {
		s, err := storage.Open(ctx, viewstest.NewDataDir(t))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		id, err := s.ServerID(ctx)
		if err != nil {
			t.Fatal(err)
		}
		keys, err := s.ReceiptKeys(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return id, keys[0]
	}
	a, key := identity()
	b, other := identity()
	if a == b || bytes.Equal(key.Secret, other.Secret) {
		t.Fatal("two independent servers share an identity or receipt key")
	}
}
