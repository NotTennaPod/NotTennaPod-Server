package importer

import (
	"os"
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
