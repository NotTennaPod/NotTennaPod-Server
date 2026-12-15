package androiddb

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
)

// The writer and the reader share the 3.12.1 column set: a library read from
// a file, written back and read again is the same library.
func TestWriteLibraryReadsBack(t *testing.T) {
	ctx := context.Background()
	files, _ := filepath.Glob("testdata/android-3.12.1/*.db")
	gen, _ := filepath.Glob("../../../contract/vectors/import/*.db")
	if len(files) < 4 || len(gen) == 0 {
		t.Fatal("fixtures missing")
	}
	for _, f := range append(files, gen...) {
		t.Run(filepath.Base(f), func(t *testing.T) {
			lib, err := Read(ctx, f, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(t.TempDir(), "written.db")
			if err := WriteLibrary(ctx, out, lib); err != nil {
				t.Fatal(err)
			}
			again, err := Read(ctx, out, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			lib.Skipped, again.Skipped, lib.Export, again.Export = nil, nil, nil, nil
			if !reflect.DeepEqual(again, lib) {
				for i := range lib.Feeds {
					if i < len(again.Feeds) && !reflect.DeepEqual(again.Feeds[i], lib.Feeds[i]) {
						t.Errorf("feed %d:\n%+v\nwant\n%+v", lib.Feeds[i].ID, again.Feeds[i], lib.Feeds[i])
					}
				}
				t.Fatalf("the library read back differs (queue %v, want %v)", again.Queue, lib.Queue)
			}
		})
	}
}
