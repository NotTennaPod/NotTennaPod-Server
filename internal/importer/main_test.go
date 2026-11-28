package importer

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// Every write transaction of the package's tests is audited for the read
// model's change capture (storage.AuditViewCaptureForTesting), and every
// commit is checked by the read model's commit observer (viewstest.Main).
// Its stores ask for an ordinary fsync rather than macOS's full drive flush
// (storage.PlainFlushForTesting): nothing here can observe the difference,
// a power loss.
func TestMain(m *testing.M) {
	storage.AuditViewCaptureForTesting()
	storage.PlainFlushForTesting()
	os.Exit(viewstest.Main(m))
}

func TestReadModelObserverActive(t *testing.T) { viewstest.RequireActive(t) }

// The package's stores keep the write-ahead log and an fsync at every commit
// (synchronous=FULL); only the full flush is off.
func TestStoresUseThePlainFlush(t *testing.T) {
	s, err := storage.Open(context.Background(), filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, reader := range []bool{false, true} {
		p, err := s.Pragmas(context.Background(), reader)
		if err != nil {
			t.Fatal(err)
		}
		if p["journal_mode"] != "wal" || p["synchronous"] != "2" || p["fullfsync"] != "0" || p["checkpoint_fullfsync"] != "0" {
			t.Errorf("reader %v: %v", reader, p)
		}
	}
}
