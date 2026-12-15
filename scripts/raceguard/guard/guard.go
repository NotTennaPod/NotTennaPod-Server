// Package guard is linked into ordinary test binaries only by the overlay.
package guard

import (
	"sync/atomic"
	"testing"
)

var started atomic.Uint64

// Start counts the start in the caller, even if the worker ends before
// the scheduler next runs the test.
func Start() { started.Add(1) }

// Launch marks a method that schedules work.
func Launch[F any](f F) F {
	Start()
	return f
}

// Check runs before the test's setup and checks after its last cleanup.
// Only listed tests may call Parallel, so unlisted tests run in isolation.
func Check(t *testing.T) {
	before := started.Load()
	t.Cleanup(func() {
		if started.Load() != before {
			t.Errorf("add %s to scripts/race-tests.txt: started concurrent work", t.Name())
		}
	})
}
