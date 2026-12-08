package storage

import "testing"

// A start on an identical copy of the database file loses nothing: the data
// folder moved to another disk, copied by a backup tool and put back, or a
// volume recreated from a copy. It is not a restore, so no device or browser
// signs in again and no device recovers.
func TestAnIdenticalCopyOfTheDatabaseIsNotARestore(t *testing.T) {
	dir := t.TempDir()
	s, _, _, token := serverWithData(t, dir)
	before := epochsOf(t, s)
	data := rawCopy(t, s) // nothing is written after it
	s.Close()
	replaceFile(t, dir, data) // the same content in a new file
	s2 := openTest(t, config{dataDir: dir})
	if detected(t, before, s2) {
		t.Errorf("an identical copy was taken for a restore (%q): every account moved to a new epoch", s2.restoredBecause)
	}
	if !tokenWorks(t, s2, token) {
		t.Error("every device was signed out although nothing was lost")
	}
}
