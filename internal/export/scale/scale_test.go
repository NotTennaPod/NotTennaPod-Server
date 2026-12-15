// Package scale holds the library export's budget test (PROTOCOL §11.7):
// its stores are not observed by the read model's commit checker, whose full
// build per commit would measure itself instead of the export.
package scale

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/export"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views"
)

func TestMain(m *testing.M) {
	storage.PlainFlushForTesting()
	os.Exit(m.Run())
}

// The export's budgets (PROTOCOL §11.7), in the worst case for memory: a
// statistics unit on every episode, large show notes and many chapters, a
// share of them Unicode-heavy, and one episode larger than the page target.
// The ordinary run uses 3,000 episodes; NTP_EXPORT_SCALE=1 the supported top
// end, 100,000. It measures the build's time and file, the heap above the
// read model's baseline while two builds run at once (asserted against the
// stated bound), the write-ahead log's growth, and the latency of writes made
// during the builds.
func TestExportAtScale(t *testing.T) {
	t.Setenv("TMPDIR", "") // Measure a real drive even in a run using RAM for other stores.
	ctx := context.Background()
	n, podcasts := 3_000, 30
	if os.Getenv("NTP_EXPORT_SCALE") != "" {
		n, podcasts = 100_000, 100
	}
	const giantBytes = 40 << 20 // above the 16 MiB page target
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var account string
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		account = a.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := generateScaleLibrary(ctx, store, account, podcasts, n, giantBytes); err != nil {
		t.Fatal(err)
	}
	t.Logf("generated %d episodes in %d podcasts in %v", n, podcasts, time.Since(start).Round(time.Millisecond))

	// The read model built and warm first: the baseline.
	var version *views.Version
	if err := store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		version, err = views.BuildVersion(r.Account(account), account)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// The heap measured is what the builds hold: the collector runs at a
	// fifth of the live heap's growth, so uncollected garbage (up to the
	// read model's whole size at the default GOGC) does not count.
	defer debug.SetGCPercent(debug.SetGCPercent(20))
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	baseline := ms.HeapInuse
	var peak atomic.Uint64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		var m runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			runtime.ReadMemStats(&m)
			for {
				p := peak.Load()
				if m.HeapInuse <= p || peak.CompareAndSwap(p, m.HeapInuse) {
					break
				}
			}
		}
	}()

	// Writes go on during the builds: a loop of small commits.
	wal := filepath.Join(store.Dir(), "nottennapod.db-wal")
	walBefore := fileSize(wal)
	var latencies []time.Duration
	var writes sync.WaitGroup
	writing := make(chan struct{})
	writes.Add(1)
	go func() {
		defer writes.Done()
		for i := 0; ; i++ {
			select {
			case <-writing:
				return
			default:
			}
			begin := time.Now()
			err := store.Write(ctx, func(tx *storage.WriteTx) error {
				if err := tx.SuspendViewCapture(account); err != nil {
					return err
				}
				return tx.Account(account).PutRecord(storage.RecordRow{Entity: "account", EntityID: account, FieldGroup: "export_probe",
					Value: fmt.Sprintf(`{"n":%d}`, i), Provenance: `[]`})
			})
			if err != nil {
				t.Error(err)
				return
			}
			latencies = append(latencies, time.Since(begin))
			time.Sleep(5 * time.Millisecond)
		}
	}()

	dir := t.TempDir()
	var builds sync.WaitGroup
	results := make([]export.Stats, 2)
	durations := make([]time.Duration, 2)
	for i := range 2 {
		builds.Add(1)
		go func() {
			defer builds.Done()
			begin := time.Now()
			err := store.Read(ctx, func(r *storage.ReadTx) error {
				var err error
				results[i], err = export.WriteFile(ctx, export.StoreSource{Reader: r.Account(account)}, filepath.Join(dir, fmt.Sprintf("export-%d.db", i)),
					export.Options{ExportTime: 1_790_000_000_000})
				return err
			})
			durations[i] = time.Since(begin)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	builds.Wait()
	close(stop)
	<-sampled
	close(writing)
	writes.Wait()
	walAfter := fileSize(wal)
	runtime.KeepAlive(version)
	if t.Failed() {
		return
	}
	st := results[0]
	if st.Episodes != n || st.Units != n || st.Items != 2*n {
		t.Fatalf("exported %+v, want %d episodes with a unit each", st, n)
	}
	e := st.LargestEpisodeBytes
	if e < giantBytes {
		t.Fatalf("the largest episode has %d record bytes", e)
	}
	// The bound per build: the index (about 100 bytes an episode, here with
	// slack for Go's map and slice overhead), one page of raw values (the page
	// target or the largest episode), one episode's decoding (k·E, k = 3), and
	// the file connection's page cache plus the reader's.
	perBuild := uint64(n)*400 + uint64(max(int64(export.PageBytes), e)) + 3*uint64(e) + 2*(8<<20) + (16 << 20)
	above := int64(peak.Load()) - int64(baseline)
	t.Logf("two builds: %v and %v; file %d bytes, %d rows, %d pages; largest episode %d bytes", durations[0].Round(time.Millisecond),
		durations[1].Round(time.Millisecond), fileSize(filepath.Join(dir, "export-0.db")), st.Items, st.Pages, e)
	t.Logf("heap: baseline %d MiB, peak %+d MiB above it, bound %d MiB for two builds", baseline>>20, above>>20, (2*perBuild)>>20)
	if above > int64(2*perBuild) {
		t.Errorf("two builds held %d MiB above the read model's baseline, over the bound of %d MiB", above>>20, (2*perBuild)>>20)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	if len(latencies) == 0 {
		t.Fatal("no write was made during the builds")
	}
	p99 := latencies[len(latencies)*99/100]
	t.Logf("writes during the builds: %d, median %v, p99 %v; WAL %d → %d bytes", len(latencies), latencies[len(latencies)/2], p99, walBefore,
		walAfter)
	// The builds never take the writer: a write waits only for other writes.
	if p99 > 2*time.Second {
		t.Errorf("writes during the builds took up to %v (p99)", p99)
	}
}

func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// generateScaleLibrary writes the worst case for the export's memory.
func generateScaleLibrary(ctx context.Context, store *storage.Store, account string, podcasts, n, giantBytes int) error {
	notes := strings.Repeat("<p>Show notes with links https://example.invalid/notes and text.</p>", 300) // ~20 KB
	cjk := strings.Repeat("<p>播客的节目说明 🎧🎙️ エピソード</p>", 400)                                               // ~20 KB, 3–4 bytes a character
	var chapters []string
	for c := range 40 {
		chapters = append(chapters, fmt.Sprintf(`{"image_url":null,"link":null,"start":"%d","title":"Chapter %d 章节"}`, c*60_000, c))
	}
	chapterList := "[" + strings.Join(chapters, ",") + "]"
	const now = int64(1_790_000_000_000)
	per := n / podcasts
	batch := 2_000
	written := 0
	for written < n {
		end := min(n, written+batch)
		err := store.Write(ctx, func(tx *storage.WriteTx) error {
			if err := tx.SuspendViewCapture(account); err != nil {
				return err
			}
			a := tx.Account(account)
			for k := written; k < end; k++ {
				i, j := k/per, k%per
				if i >= podcasts {
					i, j = podcasts-1, k-(podcasts-1)*per
				}
				p := fmt.Sprintf("p1:scale%04d", i)
				node := fmt.Sprintf("00000000-%04x-4000-8000-00000000c0de", i)
				if j == 0 {
					if err := a.InsertNode(node, "decision", int64(i), nil); err != nil {
						return err
					}
					if err := a.CreatePodcast(p, node); err != nil {
						return err
					}
					for g, v := range map[string]string{
						"identity":     fmt.Sprintf(`{"aliases":[],"refresh_url":"https://example.invalid/feed/%d.xml"}`, i),
						"subscription": `{"generation_id":"g","state":"subscribed"}`,
						"metadata":     fmt.Sprintf(`{"title":"Podcast %d","link":null,"description":"About it","funding":[]}`, i),
					} {
						if err := a.PutRecord(storage.RecordRow{Entity: "podcast", EntityID: p, FieldGroup: g, Value: v, Provenance: `[]`}); err != nil {
							return err
						}
					}
				}
				e := fmt.Sprintf("e1:scale%04d-%06d", i, j)
				body := notes
				if k%3 == 0 {
					body = cjk
				}
				if k == n/2 {
					body = strings.Repeat("x", giantBytes) // one episode above the page target
				}
				pub := now - int64(k)*3_600_000
				last := now - int64(k%1000)*60_000
				recs := map[string]string{
					"identity": fmt.Sprintf(`{"occurrence":{"enclosure_url":"https://example.invalid/%d/%d.mp3","guid":"g%d-%d","k":"rss-guid","v":"g%d-%d"},"podcast_id":%q}`,
						i, j, i, j, i, j, p),
					"metadata": fmt.Sprintf(`{"title":"Episode %d 第%d集","description":%q,"pub_date":%d,"chapters":%s,"media":{"url":"https://example.invalid/%d/%d.mp3","size":"1000000","mime_type":"audio/mpeg","duration":1800000}}`,
						j, j, body, pub, chapterList, i, j),
					"play_state":  `{"generation_id":"g","play_state":"played"}`,
					"position":    `{"claim_id":"c","generation_id":"g","position":1000}`,
					"last_played": fmt.Sprintf(`{"generation_id":"g","time":%d}`, last),
					"played_time": `{"generation_id":"g","played_ms":600000}`,
					"history":     fmt.Sprintf(`{"generation_id":"g","time":%d}`, last),
					"statistics_units": fmt.Sprintf(`{"generation_id":"g","units":[{"id":"u-%d","played_ms":300000,"last_played":%d,"history":%d,"duration_ms":1800000,"played":true,"position":0}]}`,
						k, last-86_400_000, last-86_400_000),
				}
				if err := a.AddEpisode(e, p, `{}`, node); err != nil {
					return err
				}
				if err := a.PutCatalogItem(storage.CatalogItem{EpisodeID: e, PodcastID: p, FirstNode: node, PubDate: pub}); err != nil {
					return err
				}
				for g, v := range recs {
					if err := a.PutRecord(storage.RecordRow{Entity: "episode", EntityID: e, FieldGroup: g, Value: v, Provenance: `[]`}); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		written = end
	}
	return nil
}
