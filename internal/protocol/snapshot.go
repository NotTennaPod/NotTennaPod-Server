package protocol

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/backupsched"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/private"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// ViewLifetime is how long an unused snapshot view is kept.
const ViewLifetime = 24 * time.Hour

// SupersededViewIdle is how long an installation's older view of a mode is
// kept unread once it has a newer one.
const SupersededViewIdle = 10 * time.Minute

var errViewExpired = protoErr(410, "view_expired", "This snapshot expired; start it again.")

var errViewSpace = &Error{Status: 503, Code: "server_busy", Message: "The server is short of disk space for snapshots; try again later.",
	RetryAfter: time.Minute}

// ViewRegistry tracks snapshot views being built or read, so cleanup never removes them (PROTOCOL
// §6.7). It also knows every published view, so an equivalent request reuses one and a newer view
// supersedes older ones.
type ViewRegistry struct {
	dir      string
	mu       sync.Mutex
	building map[string]bool
	builds   map[string]*viewBuild // equivalent requests' shared builds
	pinned   map[string]int
	offsets  map[string][]int64
	views    map[string]viewMeta // published views by ID
	order    map[string]uint64   // their publication order (views kept from a previous run first)
	counter  uint64
	now      func() time.Time
	builders sync.WaitGroup // builds that go on after their requests were answered
	wait     time.Duration  // test seam (0: ViewWait)
	// beforeBuild, a test seam, runs as each build starts (nil: none).
	beforeBuild func()
	// FreeBytes and Headroom bound view storage like the backups' check:
	// a view is built only while the views' disk keeps Headroom free.
	FreeBytes func(dir string) (int64, error)
	Headroom  func() int64
}

// NewViewRegistry prepares dir (a real, private folder: private.RealDir) and
// removes orphaned .tmp files, which can only exist from a previous run: call
// before serving.
func NewViewRegistry(dir string, now func() time.Time) (*ViewRegistry, error) {
	if now == nil {
		now = time.Now
	}
	if err := private.RealDir(dir); err != nil {
		return nil, err
	}
	dataDir := filepath.Dir(dir)
	v := &ViewRegistry{dir: dir, building: map[string]bool{}, builds: map[string]*viewBuild{}, pinned: map[string]int{},
		offsets: map[string][]int64{},
		views:   map[string]viewMeta{}, order: map[string]uint64{}, now: now, FreeBytes: storage.FreeBytes,
		Headroom: func() int64 { return backupsched.Headroom(dataDir) }}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name()] = true
	}
	for name := range names {
		// Orphans of an interrupted build or publication: temporary files, and
		// data files whose metadata (renamed last) never appeared.
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(dir, name))
		} else if id, ok := strings.CutSuffix(name, ".jsonl"); ok && !names[id+".json"] {
			_ = os.Remove(filepath.Join(dir, name))
		} else if id, ok := strings.CutSuffix(name, ".json"); ok {
			if m, err := readMeta(filepath.Join(dir, name)); err == nil {
				v.views[id] = m
			}
		}
	}
	loaded := slices.Collect(maps.Keys(v.views))
	slices.SortFunc(loaded, func(a, b string) int {
		return cmp.Or(cmp.Compare(v.views[a].CreatedAt, v.views[b].CreatedAt), strings.Compare(a, b))
	})
	for _, id := range loaded {
		v.counter++
		v.order[id] = v.counter
	}
	return v, nil
}

type viewMeta struct {
	AccountID      string `json:"account_id"`
	LogID          string `json:"log_id"`
	Epoch          int64  `json:"epoch"`
	HeadSeq        int64  `json:"head_seq"`
	HeadDigest     string `json:"head_digest"`
	InstallID      string `json:"install_id"`
	ItemCount      int64  `json:"item_count"`
	SnapshotDigest string `json:"snapshot_digest"`
	CreatedAt      int64  `json:"created_at"`
	// Mode and FieldGroups, with the installation and head, make a view's
	// key: an equivalent request reuses the view.
	Mode        string `json:"mode,omitempty"`
	FieldGroups string `json:"field_groups,omitempty"`
	Variant     string `json:"variant,omitempty"`
	// StampTime is the time of the stamp a state snapshot's floor carries
	// (0: none), issued at the view's head.
	StampTime int64 `json:"stamp_time,omitempty"`
	// Delta is a state snapshot's form (nil for any other view): every
	// page says it (PROTOCOL §17.11).
	Delta *bool `json:"delta,omitempty"`
}

// fieldGroupsKey is a request's field groups, sorted, as the view key holds them.
func fieldGroupsKey(groups []string) string {
	sorted := slices.Clone(groups)
	slices.Sort(sorted)
	b, _ := json.Marshal(sorted)
	return string(b)
}

func (v *ViewRegistry) paths(id string) (data, meta string) {
	return filepath.Join(v.dir, id+".jsonl"), filepath.Join(v.dir, id+".json")
}

// Sweep deletes views unused for ViewLifetime, views whose lineage is no
// longer current (current reports the account's current log and epoch) and
// superseded views unread for SupersededViewIdle, skipping views being built
// or read.
func (v *ViewRegistry) Sweep(current func(accountID string) (logID string, epoch int64, ok bool)) {
	entries, err := os.ReadDir(v.dir)
	if err != nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, e := range entries {
		id, isMeta := strings.CutSuffix(e.Name(), ".json")
		if !isMeta || v.building[id] || v.pinned[id] > 0 {
			continue
		}
		_, metaPath := v.paths(id)
		info, err := os.Stat(metaPath)
		if err != nil {
			continue
		}
		stale := v.now().Sub(info.ModTime()) > ViewLifetime
		if !stale && current != nil {
			if m, err := readMeta(metaPath); err == nil {
				logID, epoch, ok := current(m.AccountID)
				stale = !ok || logID != m.LogID || epoch != m.Epoch
			}
		}
		if stale {
			v.removeLocked(id)
		}
	}
	v.pruneSupersededLocked()
}

// removeLocked deletes a published view (v.mu held).
func (v *ViewRegistry) removeLocked(id string) {
	data, metaPath := v.paths(id)
	_ = os.Remove(metaPath)
	_ = os.Remove(data)
	delete(v.offsets, id)
	delete(v.views, id)
	delete(v.order, id)
}

// pruneSupersededLocked deletes an installation's older views of a mode,
// once it has a newer one and none of their pages has been read for
// SupersededViewIdle (v.mu held). Views being built or read stay.
func (v *ViewRegistry) pruneSupersededLocked() {
	type group struct{ account, install, mode string }
	newestID := map[group]string{}
	for id, m := range v.views {
		g := group{m.AccountID, m.InstallID, m.Mode}
		if n, ok := newestID[g]; !ok || v.order[id] > v.order[n] {
			newestID[g] = id
		}
	}
	for id, m := range v.views {
		g := group{m.AccountID, m.InstallID, m.Mode}
		if id == newestID[g] || v.building[id] || v.pinned[id] > 0 {
			continue
		}
		_, metaPath := v.paths(id)
		if v.now().Sub(modTime(metaPath)) >= SupersededViewIdle {
			v.removeLocked(id)
		}
	}
}

// find returns a published view equivalent to a request at head: the same
// account, installation, mode, head and field groups ("" if none).
func (v *ViewRegistry) find(req SnapshotRequest, head storage.Head) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.findLocked(req, head)
}

func (v *ViewRegistry) findLocked(req SnapshotRequest, head storage.Head) string {
	digest := hex.EncodeToString(head.Digest)
	groups := fieldGroupsKey(req.FieldGroups)
	for id, m := range v.views {
		if m.AccountID == req.AccountID && m.InstallID == req.InstallID && m.Mode == req.Mode && m.FieldGroups == groups && m.Variant == req.variant() &&
			m.LogID == head.LogID && m.Epoch == head.Epoch && m.HeadSeq == head.Seq && m.HeadDigest == digest && !v.building[id] {
			_, metaPath := v.paths(id)
			if v.now().Sub(modTime(metaPath)) <= ViewLifetime {
				return id
			}
		}
	}
	return ""
}

// viewSpaceStep is how much of a view is written between free-space checks.
const viewSpaceStep = 256 << 10

// ViewWait is how long a snapshot request waits for its view to be built
// before it answers server_busy, as a push does (PushWait): under every
// client's 30 s idle timeout.
const ViewWait = PushWait

// viewBuild is a view being built for equivalent requests, which share it.
type viewBuild struct {
	started time.Time
	done    chan struct{}
	id      string
	err     error
	// written and total are the build's progress: the items written and
	// how many it expects (0: not known yet).
	written, total atomic.Int64
	ended          time.Time // when it ended (v.mu)
}

// SetViewWaitForTest sets how long a snapshot request waits for its view
// (0: ViewWait) and f to run as each build starts (nil: none).
func (v *ViewRegistry) SetViewWaitForTest(d time.Duration, f func()) {
	v.mu.Lock()
	v.wait, v.beforeBuild = d, f
	v.mu.Unlock()
}

// Wait waits for the builds that went on after their requests were
// answered; end the context they run in first.
func (v *ViewRegistry) Wait() { v.builders.Wait() }

// coalesce returns the view equivalent requests share: one already
// published at head, or the result of the request's job, which build makes
// when none is running. The job is keyed as PROTOCOL §17.11 keys it (the
// installation, mode, field groups, since and keys, in the library's
// lineage), not by the head, so a repeat joins the running build even
// after commits moved the head. A build runs in ctx, which its client
// leaving does not end, to its end. A protocol-2 request whose job is still
// running after 250 ms answers with its progress (errBuilding); a protocol-1
// request waits for it up to ViewWait and then answers server_busy with
// retry_after, which protocol-1 clients repeat (§6.7). The job's result, a
// view or the error that ended it, goes to the first request that finds
// it finished; one nobody comes back for is dropped after
// SupersededViewIdle.
func (v *ViewRegistry) coalesce(ctx context.Context, req SnapshotRequest, head storage.Head, build func(*viewBuild) (string, error)) (string, error) {
	key := strings.Join([]string{req.AccountID, req.InstallID, req.Mode, fieldGroupsKey(req.FieldGroups), req.variant(), head.LogID,
		strconv.FormatInt(head.Epoch, 10)}, "\x00")
	v.mu.Lock()
	if id := v.findLocked(req, head); id != "" {
		v.mu.Unlock()
		return id, nil
	}
	wait := v.wait
	if wait <= 0 {
		wait = ViewWait
	}
	b := v.builds[key]
	if b != nil && !b.ended.IsZero() && v.now().Sub(b.ended) > SupersededViewIdle {
		delete(v.builds, key)
		b = nil
	}
	if b == nil {
		b = &viewBuild{started: time.Now(), done: make(chan struct{})}
		v.builds[key] = b
		before := v.beforeBuild
		v.builders.Add(1)
		go func() {
			defer v.builders.Done()
			if before != nil {
				before()
			}
			id, err := build(b)
			if err != nil && ctx.Err() == nil {
				slog.Warn("sync: a snapshot's view was not built; its next request is answered with the error", "account", req.AccountID,
					"install_id", req.InstallID, "mode", req.Mode, "error", err)
			}
			v.mu.Lock()
			b.id, b.err, b.ended = id, err, v.now()
			v.mu.Unlock()
			close(b.done)
		}()
	}
	v.mu.Unlock()
	// Give a small library a chance to finish without a two-second retry.
	if req.Protocol >= Version2 {
		wait = 250 * time.Millisecond
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-b.done:
		v.mu.Lock()
		if v.builds[key] == b {
			delete(v.builds, key)
		}
		v.mu.Unlock()
		return b.id, b.err
	case <-timer.C:
		if req.Protocol >= Version2 {
			return "", &errBuilding{Building{Done: b.written.Load(), Total: b.total.Load(), RetryAfter: buildingRetry}}
		}
		return "", busyFor(time.Since(b.started), "This server is still preparing this snapshot; ask again shortly.")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// buildingRetry is how long a protocol-2 client waits before it repeats a
// snapshot request whose view is being built.
const buildingRetry = 2 * time.Second

// errBuilding is a view still being built for a protocol-2 request.
type errBuilding struct{ Building }

func (e *errBuilding) Error() string { return "protocol: the snapshot's view is being built" }

// checkSpace refuses a new view (server_busy) unless the views' disk keeps
// the backups' headroom free.
func (v *ViewRegistry) checkSpace() error {
	if v.FreeBytes == nil || v.Headroom == nil {
		return nil
	}
	free, err := v.FreeBytes(v.dir)
	if err != nil || free < v.Headroom() {
		return errViewSpace
	}
	return nil
}

func readMeta(path string) (viewMeta, error) {
	var m viewMeta
	b, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	return m, err
}

// SnapshotRequest is a decoded snapshot request.
type SnapshotRequest struct {
	AccountID       string
	Mode            string // attach, upgrade or recovery (PROTOCOL §6.11)
	RecoveryID      string // recovery: the recovery the snapshot opens or resumes
	Cursor          *contract.Cursor
	FieldGroups     []string
	InstallID       string
	AckedInstallSeq int64
	Page            string
	Limit           int
	// Authorize checks the caller again in the transaction that opens a
	// recovery (recovery snapshots; nil otherwise). AuthorizeRead checks it
	// in every read that builds or serves a view, of every mode (nil: none).
	Authorize     Authorize
	AuthorizeRead AuthorizeRead
	// Protocol 2 (PROTOCOL §17.11): the request's version, a state
	// snapshot's since and the keys the device lists, and the stamp an
	// upgrade presents (§17.9).
	Protocol  int
	Since     *Since
	Keys      []storage.RecordKey
	SyncStamp map[string]any
	// Chain is a protocol-2 recovery snapshot's chain: the commits the
	// device holds, its cursor first (PROTOCOL §17.14, "The fork").
	Chain []ChainCommit
}

// variant is what besides its mode and field groups makes a request's view
// its own: a state snapshot's since and listed keys.
func (r SnapshotRequest) variant() string {
	if r.Since == nil && len(r.Keys) == 0 {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(r.Since.key()))
	for _, k := range r.Keys {
		h.Write([]byte("\x00" + k.Entity + "\x00" + k.EntityID + "\x00" + k.FieldGroup))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Building answers a protocol-2 snapshot request whose view is still being
// materialized (PROTOCOL §17.11): 202 with its progress; the same request
// repeated after RetryAfter gets the first page once the view is ready.
type Building struct {
	Done, Total int64
	RetryAfter  time.Duration
}
type SnapshotResponse struct {
	Head             string         `json:"head"`
	HasMore          bool           `json:"has_more"`
	Next             string         `json:"next,omitempty"`
	InstallWatermark int64          `json:"install_watermark"`
	Items            []any          `json:"items"`
	Manifest         map[string]any `json:"manifest,omitempty"`
	// Prefix answers a recovery snapshot whose cursor names a commit the
	// restored log still has (PROTOCOL §6.11): Cursor re-issues it in the current
	// epoch and the device catches up by pulls.
	Prefix bool   `json:"prefix,omitempty"`
	Cursor string `json:"cursor,omitempty"`
	// Fork is a protocol-2 prefix answer's fork (instead of Cursor): the
	// device catches up with a delta state snapshot from it. NoPrefix is
	// protocol 2's {prefix: false, head}: a full state snapshot follows
	// (PROTOCOL §17.14).
	Fork     map[string]any `json:"-"`
	NoPrefix bool           `json:"-"`
	// Building is set instead of a page while a protocol-2 request's view
	// is materialized.
	Building *Building `json:"-"`
	// Delta is a state snapshot page's form: true for a delta, false for a
	// full snapshot (nil for other modes).
	Delta *bool `json:"-"`
}

// Snapshot serves one page of a durable snapshot view (PROTOCOL §6.4).
func (s *Service) Snapshot(ctx context.Context, req SnapshotRequest) (*SnapshotResponse, error) {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	viewID, index, part := "", int64(0), int64(0)
	limit := req.Limit
	if req.Mode == "recovery" && req.Page == "" {
		if prefix, err := s.openRecovery(ctx, req); err != nil || prefix != nil {
			return prefix, err
		}
		// A first request for one item (a phone opening its recovery) or
		// without a cursor (a browser, which recovers from its journal) only
		// opens it: no view is built for an answer that is not used. Its
		// next page builds the view when asked (PROTOCOL §6.11). In protocol
		// 2 the answer says a full state snapshot follows (§17.14).
		if limit == 1 && req.Protocol >= Version2 {
			return s.recoveryNoPrefix(ctx, req)
		}
		if limit == 1 || req.Cursor == nil {
			return s.recoveryOpened(ctx, keys[0], req)
		}
	}
	if req.Page == "" {
		viewID, err = s.view(ctx, req)
		var building *errBuilding
		if errors.As(err, &building) {
			s.noteSnapshot(ctx, req, nil)
			return &SnapshotResponse{Building: &building.Building}, nil
		}
		if err != nil {
			return nil, err
		}
	} else {
		// A page token serves only the mode (and recovery) it was issued
		// for: a recovery's page asked as an attach would skip its checks.
		f, ok := openToken(keys, req.Page)
		if !ok || tokenString(f, "kind") != "snapshot" || tokenString(f, "account") != req.AccountID || tokenString(f, "install") != req.InstallID ||
			tokenString(f, "mode") != req.Mode || tokenString(f, "recovery") != req.RecoveryID {
			return nil, errBadToken
		}
		viewID = tokenString(f, "view")
		index, _ = tokenInt(f, "next_index")
		part, _ = tokenInt(f, "next_part")
		if l, _ := tokenInt(f, "limit"); l > 0 {
			limit = int(l)
		}
		if viewID == "" && req.Mode == "recovery" {
			// The page after a recovery's opening answer: the view starts now.
			viewID, err = s.view(ctx, req)
			var building *errBuilding
			if errors.As(err, &building) {
				return &SnapshotResponse{Building: &building.Building}, nil
			}
			if err != nil {
				return nil, err
			}
			index, part = 0, 0
		}
	}
	if limit <= 0 || limit > DefaultPageCommits {
		limit = DefaultPageCommits
	}
	var served viewMeta
	resp, err := s.Views.page(keys[0], req, viewID, index, part, limit, func(m viewMeta) (int64, error) {
		served = m
		// A view of a lineage that is no longer current is expired; the
		// watermark is the installation's at the view's head.
		var watermark int64
		err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
			// Every page is the account's content: the caller is checked
			// again in the read that serves it.
			if err := authorizedRead(r, req); err != nil {
				return err
			}
			acct := r.Account(req.AccountID)
			h, err := acct.Head()
			if err != nil {
				return err
			}
			if h.LogID != m.LogID || h.Epoch != m.Epoch || h.Seq < m.HeadSeq {
				return errViewExpired
			}
			// The view's head must still be in the log (a rolled-back database
			// with the same log and epoch would otherwise serve a foreign view).
			if d, err := acct.CommitDigest(m.HeadSeq); err != nil || hex.EncodeToString(d) != m.HeadDigest {
				return errViewExpired
			}
			watermark, err = acct.WatermarkAt(req.InstallID, m.HeadSeq)
			return err
		})
		return watermark, err
	})
	if err != nil {
		return nil, err
	}
	// The last page delivers the state snapshot's stamp (PROTOCOL §17.8).
	var issued *storage.IssuedStamp
	if !resp.HasMore && served.StampTime > 0 {
		issued = &storage.IssuedStamp{LogID: served.LogID, Epoch: served.Epoch, Seq: served.HeadSeq, Time: served.StampTime}
	}
	s.noteSnapshot(ctx, req, issued)
	return resp, nil
}

// noteSnapshot writes a snapshot request's stamp bookkeeping: an upgrade
// names its cursor, and the last page of a state snapshot was issued its
// stamp.
func (s *Service) noteSnapshot(ctx context.Context, req SnapshotRequest, issued *storage.IssuedStamp) {
	var presented *contract.Cursor
	if req.Mode == "upgrade" {
		presented = req.Cursor
	}
	if presented == nil && issued == nil {
		return
	}
	var n *storage.SyncNote
	if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		n, err = syncNote(r.Account(req.AccountID), req.InstallID, presented, issued)
		return err
	}); err != nil {
		slog.Warn("sync: a snapshot's stamp bookkeeping was not read", "account", req.AccountID, "install_id", req.InstallID, "error", err)
		return
	}
	s.noteSync(ctx, req.AccountID, req.InstallID, n)
}

// recoveryOpened answers a recovery snapshot request that only opens its
// recovery: the account's head and the installation's watermark there, no
// items, and a next page that starts the snapshot.
func (s *Service) recoveryOpened(ctx context.Context, key storage.ReceiptKey, req SnapshotRequest) (*SnapshotResponse, error) {
	var head storage.Head
	var watermark int64
	if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		if err := authorizedRead(r, req); err != nil {
			return err
		}
		acct := r.Account(req.AccountID)
		var err error
		if head, err = acct.Head(); err != nil {
			return err
		}
		watermark, err = acct.WatermarkAt(req.InstallID, head.Seq)
		return err
	}); err != nil {
		return nil, err
	}
	cursor, err := contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: head.Digest}.Encode()
	if err != nil {
		return nil, err
	}
	next, err := sealToken(key, map[string]any{"kind": "snapshot", "account": req.AccountID, "install": req.InstallID,
		"mode": req.Mode, "recovery": req.RecoveryID, "view": "", "next_index": int64(0), "next_part": int64(0), "limit": int64(req.Limit)})
	if err != nil {
		return nil, err
	}
	return &SnapshotResponse{Head: cursor, HasMore: true, Next: next, InstallWatermark: watermark, Items: []any{}}, nil
}

// recoveryNoPrefix answers a protocol-2 recovery snapshot whose device
// lists no commit of the current chain at or after F: {prefix: false,
// head}, without building any view (PROTOCOL §17.14).
func (s *Service) recoveryNoPrefix(ctx context.Context, req SnapshotRequest) (*SnapshotResponse, error) {
	var head storage.Head
	if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		if err := authorizedRead(r, req); err != nil {
			return err
		}
		var err error
		head, err = r.Account(req.AccountID).Head()
		return err
	}); err != nil {
		return nil, err
	}
	cursor, err := contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Digest: head.Digest}.Encode()
	return &SnapshotResponse{NoPrefix: true, Head: cursor}, err
}

// authorizedRead runs a snapshot's authorization in a read transaction
// (nil: none) and checks the installation.
func authorizedRead(r *storage.ReadTx, req SnapshotRequest) error {
	return callerRead(r, req.AuthorizeRead, req.InstallID)
}

// callerRead runs authorize in a read transaction (nil: none) and checks
// that the caller is installation installID.
func callerRead(r *storage.ReadTx, authorize AuthorizeRead, installID string) error {
	if authorize == nil {
		return nil
	}
	inst, err := authorize(r)
	if err != nil {
		return err
	}
	if inst.InstallID != installID {
		return protoErr(403, "forbidden", "install_id is not this credential's installation.")
	}
	return nil
}

// CurrentLineage reports an account's current log and epoch (for Sweep).
func (s *Service) CurrentLineage(ctx context.Context) func(accountID string) (string, int64, bool) {
	return func(accountID string) (string, int64, bool) {
		var logID string
		var epoch int64
		err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
			h, err := r.Account(accountID).Head()
			logID, epoch = h.LogID, h.Epoch
			return err
		})
		return logID, epoch, err == nil
	}
}

// view returns a view for a first page: an equivalent one already published
// (its checks run again here), or a new one if the views' disk has room.
func (s *Service) view(ctx context.Context, req SnapshotRequest) (string, error) {
	var head storage.Head
	err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		if err := authorizedRead(r, req); err != nil {
			return err
		}
		acct := r.Account(req.AccountID)
		// A recovering device's catch-up waits for its derivation, and
		// starts no view meanwhile (PROTOCOL §17.11).
		if req.Protocol >= Version2 && req.Mode != "recovery" {
			if err := s.catchUpBusy(acct, req.AccountID, req.InstallID); err != nil {
				return err
			}
		}
		if err := s.checkUpgrade(acct, req); err != nil {
			return err
		}
		var err error
		head, err = acct.Head()
		return err
	})
	if err != nil {
		return "", err
	}
	if id := s.Views.find(req, head); id != "" {
		return id, nil
	}
	if err := s.Views.checkSpace(); err != nil {
		return "", err
	}
	return s.Views.coalesce(ctx, req, head, func(b *viewBuild) (string, error) { return s.buildView(ctx, req, b) })
}

// checkUpgrade checks an upgrade snapshot's cursor: a checked request
// (PROTOCOL §17.9).
func (s *Service) checkUpgrade(acct *storage.AccountReader, req SnapshotRequest) error {
	if req.Mode != "upgrade" {
		return nil
	}
	consumed, err := acct.ConsumedSeq(req.InstallID)
	if err != nil {
		return err
	}
	keys, err := s.Store.ReceiptKeys(context.Background())
	if err != nil {
		return err
	}
	err = checkCursor(acct, cursorCheck{keys: keys, accountID: req.AccountID, installID: req.InstallID, cursor: *req.Cursor,
		acked: req.AckedInstallSeq, consumed: consumed, history: CheckedRequest, stamp: req.SyncStamp, now: s.Now().UnixMilli()})
	return libraryError(err, req.Protocol, acct)
}

// buildView materializes the account's snapshot at its current head from one
// read transaction into a published view and returns its ID, noting its
// progress on b: a state snapshot (PROTOCOL §17.11) for a state request
// and for every snapshot of a compacted account, otherwise the archive
// (§6.7).
func (s *Service) buildView(ctx context.Context, req SnapshotRequest, b *viewBuild) (string, error) {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return "", fmt.Errorf("protocol: no receipt key: %v", err)
	}
	var u [16]byte
	if _, err := rand.Read(u[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(u[:])
	v := s.Views
	v.mu.Lock()
	v.building[id] = true
	v.mu.Unlock()
	defer func() {
		v.mu.Lock()
		delete(v.building, id)
		v.mu.Unlock()
	}()
	tmp := filepath.Join(v.dir, id+".tmp")
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp) // no-op once renamed
	w := bufio.NewWriterSize(file, 1<<20)
	meta := viewMeta{AccountID: req.AccountID, InstallID: req.InstallID, CreatedAt: s.Now().UnixMilli(), Mode: req.Mode,
		FieldGroups: fieldGroupsKey(req.FieldGroups), Variant: req.variant()}
	digest := contract.GenesisDigest
	var count, written, checked int64
	emit := func(item map[string]any) error {
		c, err := contract.Canonical(item)
		if err != nil {
			return err
		}
		if digest, err = contract.ChainDigest(digest, c); err != nil {
			return err
		}
		count++
		b.written.Add(1)
		if _, err := w.Write(c); err != nil {
			return err
		}
		if err := w.WriteByte('\n'); err != nil {
			return err
		}
		// Free space is checked as the view is written: below the reserve the
		// build stops.
		if written += int64(len(c)) + 1; written-checked >= viewSpaceStep {
			checked = written
			if err := w.Flush(); err != nil {
				return err
			}
			return v.checkSpace()
		}
		return nil
	}
	err = s.Store.Read(ctx, func(r *storage.ReadTx) error {
		if err := authorizedRead(r, req); err != nil {
			return err
		}
		acct := r.Account(req.AccountID)
		if err := s.checkUpgrade(acct, req); err != nil {
			return err
		}
		head, err := acct.Head()
		if err != nil {
			return err
		}
		meta.LogID, meta.Epoch, meta.HeadSeq, meta.HeadDigest = head.LogID, head.Epoch, head.Seq, hex.EncodeToString(head.Digest)
		_, compacted, err := acct.CompactionState()
		if err != nil {
			return err
		}
		if req.Mode == "state" || compacted && (req.Mode == "attach" || req.Mode == "upgrade") {
			st, err := stateFor(acct, keys[0], req, head, s.Now().UnixMilli())
			if err != nil {
				return err
			}
			meta.StampTime, meta.Delta = st.issued.Time, &st.delta
			if !st.delta {
				n, err := acct.RecordCount()
				if err != nil {
					return err
				}
				b.total.Store(n)
			}
			return emitState(accountState{acct}, st, emit)
		}
		// The archive in causal order: storage keeps every node's place in
		// it as its rank.
		order, err := acct.RankedNodes()
		if err != nil {
			return err
		}
		// A node's kept receipts travel beside its own, in receipt order: a node whose own receipt
		// rejects it is a node by a kept provisional receipt, which takes its place here; its
		// rejection follows with the rejected facts.
		superseded, err := acct.SupersededByFact()
		if err != nil {
			return err
		}
		for _, n := range order {
			id := n.ID
			if n.Kind == "decision" {
				d, err := acct.DecisionBytes(id)
				if err != nil {
					return err
				}
				obj, err := contract.DecodeJSON(d)
				if err != nil {
					return err
				}
				if err := emit(map[string]any{"decision": obj}); err != nil {
					return err
				}
				continue
			}
			if err := emitNode(acct, id, superseded[id], emit); err != nil {
				return err
			}
		}
		rejected, err := acct.RejectedFacts()
		if err != nil {
			return err
		}
		for _, f := range rejected {
			if err := emitFact(acct, f.OpID, emit); err != nil {
				return err
			}
		}
		records, err := acct.Records(req.FieldGroups)
		if err != nil {
			return err
		}
		for _, rec := range records {
			value, err := contract.DecodeJSON([]byte(rec.Value))
			if err != nil {
				return err
			}
			prov, err := contract.DecodeJSON([]byte(rec.Provenance))
			if err != nil {
				return err
			}
			item := map[string]any{"entity": rec.Entity, "id": rec.EntityID, "field_group": rec.FieldGroup, "value": value, "provenance": prov}
			if err := emit(map[string]any{"record": item}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		file.Close()
		return "", err
	}
	meta.ItemCount, meta.SnapshotDigest = count, hex.EncodeToString(digest)
	if err := w.Flush(); err != nil {
		file.Close()
		return "", err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return "", err
	}
	if err := v.checkSpace(); err != nil {
		file.Close()
		return "", err // the whole view must leave the reserve free
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	data, metaPath := v.paths(id)
	if err := os.Rename(tmp, data); err != nil {
		return "", err
	}
	mb, _ := json.Marshal(meta)
	metaTmp := metaPath + ".tmp"
	if err := writeSynced(metaTmp, mb); err != nil {
		return "", err
	}
	if err := os.Rename(metaTmp, metaPath); err != nil {
		return "", err
	}
	if err := private.SyncDir(v.dir); err != nil {
		return "", err
	}
	// The new view supersedes the installation's older ones of this mode.
	v.mu.Lock()
	v.views[id] = meta
	v.counter++
	v.order[id] = v.counter
	v.pruneSupersededLocked()
	v.mu.Unlock()
	return id, nil
}

func emitFact(acct *storage.AccountReader, opID string, emit func(map[string]any) error) error {
	factBytes, receiptBytes, err := acct.FactBytes(opID)
	if err != nil {
		return err
	}
	return emitAccepted(factBytes, receiptBytes, emit)
}

// emitNode emits a fact node: its own receipt, unless that rejects it, then
// the receipts kept beside it, in receipt order.
func emitNode(acct *storage.AccountReader, opID string, kept [][]byte, emit func(map[string]any) error) error {
	factBytes, receiptBytes, err := acct.FactBytes(opID)
	if err != nil {
		return err
	}
	var own struct {
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(receiptBytes, &own); err != nil {
		return err
	}
	if own.Outcome != "rejected" {
		if err := emitAccepted(factBytes, receiptBytes, emit); err != nil {
			return err
		}
	}
	for _, r := range kept {
		if err := emitAccepted(factBytes, r, emit); err != nil {
			return err
		}
	}
	return nil
}

func emitAccepted(factBytes, receiptBytes []byte, emit func(map[string]any) error) error {
	fact, err := contract.DecodeJSON(factBytes)
	if err != nil {
		return err
	}
	receipt, err := contract.DecodeJSON(receiptBytes)
	if err != nil {
		return err
	}
	return emit(map[string]any{"accepted": map[string]any{"fact": fact, "receipt": receipt}})
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// page serves one page of view id starting at (index, part).
func (v *ViewRegistry) page(key storage.ReceiptKey, req SnapshotRequest, id string, index, part int64, limit int,
	check func(viewMeta) (int64, error)) (*SnapshotResponse, error) {
	data, metaPath := v.paths(id)
	v.mu.Lock()
	if v.building[id] {
		v.mu.Unlock()
		return nil, errViewExpired
	}
	meta, err := readMeta(metaPath)
	if err != nil || meta.AccountID != req.AccountID || v.now().Sub(modTime(metaPath)) > ViewLifetime {
		v.mu.Unlock()
		return nil, errViewExpired
	}
	v.pinned[id]++
	_ = os.Chtimes(metaPath, v.now(), v.now())
	v.mu.Unlock()
	defer func() {
		v.mu.Lock()
		v.pinned[id]--
		if v.pinned[id] == 0 {
			delete(v.pinned, id)
		}
		v.mu.Unlock()
	}()
	watermark, err := check(meta)
	if err != nil {
		return nil, err
	}
	offsets, err := v.offsetsOf(id, data)
	if err != nil {
		return nil, errViewExpired
	}
	digest, _ := hex.DecodeString(meta.HeadDigest)
	head, err := contract.Cursor{LogID: meta.LogID, Epoch: meta.Epoch, Seq: meta.HeadSeq, Digest: digest}.Encode()
	if err != nil {
		return nil, err
	}
	resp := &SnapshotResponse{Head: head, InstallWatermark: watermark, Items: []any{}, Delta: meta.Delta}
	f, err := os.Open(data)
	if err != nil {
		return nil, errViewExpired
	}
	defer f.Close()
	budget := PageBytes
	for index < meta.ItemCount && len(resp.Items) < limit {
		start, end := offsets[index], offsets[index+1]-1 // without the newline
		size := int(end - start)
		if part == 0 && size <= PageBytes {
			if size > budget && len(resp.Items) > 0 {
				break
			}
			buf := make([]byte, size)
			if _, err := f.ReadAt(buf, start); err != nil {
				return nil, err
			}
			var item map[string]any
			if v, err := contract.DecodeJSON(buf); err == nil {
				item, _ = v.(map[string]any)
			}
			if item == nil {
				return nil, errors.New("protocol: corrupt snapshot view")
			}
			resp.Items = append(resp.Items, json.RawMessage(buf))
			budget -= size
			index++
			continue
		}
		if len(resp.Items) > 0 {
			break
		}
		count := (size + PageBytes - 1) / PageBytes
		from := start + part*PageBytes
		to := min(from+PageBytes, end)
		buf := make([]byte, to-from)
		if _, err := f.ReadAt(buf, from); err != nil && err != io.EOF {
			return nil, err
		}
		resp.Items = append(resp.Items, map[string]any{"item_part": map[string]any{"index": index + 1, "part_index": part,
			"part_count": count, "data": base64.RawURLEncoding.EncodeToString(buf)}})
		part++
		if int(part) == count {
			index, part = index+1, 0
		}
		break
	}
	if index < meta.ItemCount {
		resp.HasMore = true
		next, err := sealToken(key, map[string]any{"kind": "snapshot", "account": req.AccountID, "install": req.InstallID,
			"mode": req.Mode, "recovery": req.RecoveryID, "view": id, "next_index": index, "next_part": part, "limit": int64(limit)})
		if err != nil {
			return nil, err
		}
		resp.Next = next
	} else {
		resp.Manifest = map[string]any{"item_count": meta.ItemCount, "snapshot_digest": meta.SnapshotDigest}
	}
	return resp, nil
}

func modTime(path string) time.Time {
	info, err := os.Stat(path)
	if err != nil {
		return time.Time{}
	}
	return info.ModTime()
}

// offsetsOf returns item start offsets (plus the end) for a published view.
func (v *ViewRegistry) offsetsOf(id, path string) ([]int64, error) {
	v.mu.Lock()
	cached := v.offsets[id]
	v.mu.Unlock()
	if cached != nil {
		return cached, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	offsets := []int64{0}
	var pos int64
	for {
		line, err := r.ReadSlice('\n')
		pos += int64(len(line))
		if err == bufio.ErrBufferFull {
			continue
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		offsets = append(offsets, pos)
	}
	v.mu.Lock()
	v.offsets[id] = offsets
	v.mu.Unlock()
	return offsets, nil
}

// SweepViews runs view cleanup, and the expiry of abandoned recovery
// frames, every interval until ctx ends.
func (s *Service) SweepViews(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.Views.Sweep(s.CurrentLineage(ctx))
			// Abandoned recovery frames expire too.
			if err := s.Store.Write(ctx, s.expireFrames); err != nil && ctx.Err() == nil {
				slog.Warn("expiring abandoned recovery frames", "error", err)
			}
		}
	}
}
