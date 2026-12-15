package api

import (
	"compress/gzip"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/feed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

func (s *Server) syncRoutes() {
	if s.cfg.Protocol == nil {
		return
	}
	s.route("/v1/push", endpoint{method: http.MethodPost, auth: authSync, maxBody: protocol.MaxRequestBytes, handle: (*request).push})
	s.route("/v1/pull", endpoint{method: http.MethodPost, auth: authSync, handle: (*request).pull})
	// A state snapshot lists up to 20,000 keys (PROTOCOL §17.11).
	s.route("/v1/snapshot", endpoint{method: http.MethodPost, auth: authSync, maxBody: protocol.MaxRequestBytes, handle: (*request).snapshot})
	s.route("/v1/secrets/{id}", endpoint{method: http.MethodGet, auth: authSync, handle: (*request).secret})
	s.route("/v1/refresh", endpoint{method: http.MethodPost, auth: authSync, handle: (*request).refresh},
		endpoint{method: http.MethodGet, auth: authSync, handle: (*request).refreshStatus})
	s.recoveryRoutes()
}

// readProtocolBody reads the whole body and decodes it strictly (PROTOCOL
// §3.1). A protocol-2 body may be compressed (Content-Encoding: gzip,
// §17.20): the endpoint's limit bounds it decompressed, and inflating
// stops at the limit.
func (req *request) readProtocolBody() (map[string]any, error) {
	tooLarge := fail(http.StatusRequestEntityTooLarge, "payload_too_large", "The request is too large; frame large operations.")
	var body io.Reader = req.r.Body
	if enc := req.r.Header.Get("Content-Encoding"); enc != "" && enc != "identity" {
		if enc != "gzip" || req.version < protocol.Version2 {
			return nil, fail(http.StatusUnsupportedMediaType, "unsupported_media_type", "A request body may be compressed only with gzip, in protocol 2.")
		}
		zr, err := gzip.NewReader(req.r.Body)
		if err != nil {
			return nil, invalid("The request body is not valid gzip.")
		}
		defer zr.Close()
		limit := int64(maxBody)
		if req.endpoint.maxBody > 0 {
			limit = req.endpoint.maxBody
		}
		body = &boundedReader{r: zr, left: limit}
	}
	data, err := io.ReadAll(body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) || errors.Is(err, errInflatedTooLarge) {
			return nil, tooLarge
		}
		return nil, invalid("The request body could not be read.")
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		return nil, invalid("The request body is not valid protocol JSON.")
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, invalid("The request body must be an object.")
	}
	return obj, nil
}

// errInflatedTooLarge reports a compressed body that inflates past its
// limit.
var errInflatedTooLarge = errors.New("api: the request body inflates past its limit")

// boundedReader reads at most left bytes and fails, without reading
// further, at the first byte past them.
type boundedReader struct {
	r    io.Reader
	left int64
}

func (b *boundedReader) Read(p []byte) (int, error) {
	if b.left <= 0 {
		var one [1]byte
		n, err := b.r.Read(one[:])
		if n > 0 {
			return 0, errInflatedTooLarge
		}
		if err == nil {
			err = io.ErrNoProgress
		}
		return 0, err
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.r.Read(p)
	b.left -= int64(n)
	return n, err
}

func onlyFields(obj map[string]any, allowed ...string) error {
	for k := range obj {
		ok := false
		for _, a := range allowed {
			if k == a {
				ok = true
			}
		}
		if !ok {
			return invalid("Unknown field: " + k)
		}
	}
	return nil
}

func intField(obj map[string]any, k string, required bool) (int64, error) {
	v, present := obj[k]
	if !present {
		if required {
			return 0, invalid("Missing field: " + k)
		}
		return 0, nil
	}
	n, ok := v.(interface{ String() string })
	if !ok {
		return 0, invalid(k + " must be an integer.")
	}
	var x int64
	for _, c := range n.String() {
		if c < '0' || c > '9' {
			return 0, invalid(k + " must be a non-negative integer.")
		}
		x = x*10 + int64(c-'0')
	}
	return x, nil
}

func (req *request) syncCommon(obj map[string]any) (installID string, acked int64, err error) {
	installID, _ = obj["install_id"].(string)
	if installID != req.principal.cred.InstallID {
		return "", 0, fail(http.StatusForbidden, "forbidden", "install_id is not this credential's installation.")
	}
	acked, err = intField(obj, "acked_install_seq", true)
	return installID, acked, err
}

func cursorField(obj map[string]any) (contract.Cursor, error) {
	s, _ := obj["cursor"].(string)
	c, err := contract.DecodeCursor(s)
	if err != nil {
		return contract.Cursor{}, invalid("The cursor is not valid.")
	}
	return c, nil
}

func protocolError(err error) error {
	var pe *protocol.Error
	if errors.As(err, &pe) {
		e := fail(pe.Status, pe.Code, pe.Message)
		e.retryAfter = pe.RetryAfter
		e.extra = pe.Extra
		return e
	}
	return err
}

func (req *request) authorizeSync() protocol.Authorize {
	return func(tx *storage.WriteTx) (*storage.Installation, error) {
		cred, err := req.revalidate(tx)
		if err != nil {
			return nil, err
		}
		if cred.Installation == nil {
			return nil, errForbidden
		}
		return cred.Installation, nil
	}
}

// authorizeSyncRead is authorizeSync inside a read transaction.
func (req *request) authorizeSyncRead() protocol.AuthorizeRead {
	return func(tx *storage.ReadTx) (*storage.Installation, error) {
		cred, err := req.revalidateRead(tx)
		if err != nil {
			return nil, err
		}
		if cred.Installation == nil {
			return nil, errForbidden
		}
		return cred.Installation, nil
	}
}

func (req *request) push() (int, any, error) {
	obj, err := req.readProtocolBody()
	if err != nil {
		return 0, nil, err
	}
	if err := req.onlyFields(obj, []string{"cursor", "install_id", "acked_install_seq", "operations", "secrets", "stale"}, "sync_stamp"); err != nil {
		return 0, nil, err
	}
	installID, acked, err := req.syncCommon(obj)
	if err != nil {
		return 0, nil, err
	}
	cursor, err := cursorField(obj)
	if err != nil {
		return 0, nil, err
	}
	list, ok := obj["operations"].([]any)
	if !ok {
		return 0, nil, invalid("operations must be a list.")
	}
	if len(list) > protocol.MaxOperations {
		return 0, nil, fail(http.StatusRequestEntityTooLarge, "payload_too_large", "Too many operations in one push; send fewer at a time.")
	}
	preq := protocol.PushRequest{AccountID: req.principal.accountID(), Cursor: cursor, InstallID: installID, AckedInstallSeq: acked,
		Protocol: req.version}
	if preq.SyncStamp, err = stampField(obj); err != nil {
		return 0, nil, err
	}
	if raw, present := obj["secrets"]; present {
		if preq.Secrets, err = parseSecrets(raw); err != nil {
			return 0, nil, err
		}
	}
	if raw, present := obj["stale"]; present {
		// Consent for late or discarded operations (PROTOCOL §17.7).
		st, ok := raw.(map[string]any)
		if !ok {
			return 0, nil, invalid("stale must be an object.")
		}
		if err := onlyFields(st, "decision", "through_install_seq"); err != nil {
			return 0, nil, err
		}
		decision, _ := st["decision"].(string)
		through, err := intField(st, "through_install_seq", true)
		if (decision != "merge" && decision != "discard") || err != nil || through < 1 {
			return 0, nil, invalid("stale is {decision: merge or discard, through_install_seq}.")
		}
		preq.Stale = &protocol.StaleConsent{Decision: decision, Through: through}
	}
	var last int64
	for i, item := range list {
		op, ok := item.(map[string]any)
		if !ok {
			return 0, nil, invalid("Each operation must be an object.")
		}
		seq, err := intField(op, "install_seq", true)
		if err != nil || seq < 1 || (i > 0 && seq != last+1) {
			return 0, nil, invalid("install_seq must be contiguous and ascending from 1.")
		}
		last = seq
		pop := protocol.PushOp{InstallSeq: seq}
		factObj, hasFact := op["fact"]
		partObj, hasPart := op["part"].(map[string]any)
		switch {
		case hasFact && !hasPart && len(op) == 2:
			if pop.Fact, err = wholeFact(factObj, "An operation's"); err != nil {
				return 0, nil, err
			}
		case hasPart && !hasFact && len(op) == 2:
			part, err := protocol.DecodePart(partObj)
			if err != nil {
				return 0, nil, protocolError(err)
			}
			pop.Part = part
		default:
			return 0, nil, invalid("Each operation has install_seq and exactly one of fact or part.")
		}
		preq.Operations = append(preq.Operations, pop)
	}
	req.detach()
	resp, err := req.s.cfg.Protocol.PushAnswered(req.ctx, preq, req.authorizeSync())
	if err != nil {
		return 0, nil, protocolError(err)
	}
	return http.StatusOK, resp, nil
}

// wholeFact admits a fact sent whole, in a push's operation or a recovery
// upload's entry (PROTOCOL §6.4, §6.11): within the depth bound, archivable,
// and within the unframed size (a larger fact is framed as parts). holder
// names what carried it in the error.
func wholeFact(v any, holder string) (*protocol.Archived, error) {
	if contract.Depth(v) > protocol.MaxFactDepth {
		return nil, invalid("A fact nests deeper than the advertised bound.")
	}
	archived, err := protocol.ParseFact(v)
	if err != nil {
		return nil, invalid(holder + " fact cannot be archived: " + err.Error())
	}
	if len(archived.Canonical) > protocol.MaxUnframedFact {
		return nil, fail(http.StatusRequestEntityTooLarge, "payload_too_large", "Facts above the advertised size must be framed as parts.")
	}
	return archived, nil
}

// Bounds of one secret.
const (
	maxSecretField   = 4096 // bytes of a username or a password
	maxSecretOrigins = 16
)

// parseSecrets decodes the credentials sent beside facts (PROTOCOL §7.2): push and recovery upload.
//
// A request carries at most as many secrets as operations, each of bounded
// size, checked here before any transaction: sealing them holds the
// writer.
func parseSecrets(raw any) ([]protocol.Secret, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, invalid("secrets must be a list.")
	}
	if len(list) > protocol.MaxOperations {
		return nil, fail(http.StatusRequestEntityTooLarge, "payload_too_large", "Too many secrets in one request; send fewer at a time.")
	}
	var out []protocol.Secret
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok || onlyFields(m, "secret_id", "username", "password", "approved_origins") != nil {
			return nil, invalid("Each secret is {secret_id, username, password[, approved_origins]}.")
		}
		id, _ := m["secret_id"].(string)
		user, ok1 := m["username"].(string)
		pass, ok2 := m["password"].(string)
		if !contract.ValidUUID(id) || !ok1 || !ok2 {
			return nil, invalid("Each secret is {secret_id, username, password[, approved_origins]}.")
		}
		if len(user) > maxSecretField || len(pass) > maxSecretField {
			return nil, invalid("A secret's username and password are at most 4096 bytes each.")
		}
		sec := protocol.Secret{ID: id, Username: user, Password: pass}
		if raw, present := m["approved_origins"]; present {
			origins, ok := raw.([]any)
			if !ok || len(origins) > maxSecretOrigins {
				return nil, invalid("approved_origins must be a list of at most 16 origins.")
			}
			sec.ApprovedOrigins = []string{}
			for _, o := range origins {
				s, ok := o.(string)
				if !ok || !validOrigin(s) {
					return nil, invalid("Each approved origin is scheme://host:port, lower case, http or https.")
				}
				sec.ApprovedOrigins = append(sec.ApprovedOrigins, s)
			}
		}
		out = append(out, sec)
	}
	return out, nil
}

func (req *request) pull() (int, any, error) {
	obj, err := req.readProtocolBody()
	if err != nil {
		return 0, nil, err
	}
	if err := req.onlyFields(obj, []string{"cursor", "install_id", "acked_install_seq", "page", "limit"}, "sync_stamp", "pruned_through",
		"reconnect"); err != nil {
		return 0, nil, err
	}
	installID, acked, err := req.syncCommon(obj)
	if err != nil {
		return 0, nil, err
	}
	cursor, err := cursorField(obj)
	if err != nil {
		return 0, nil, err
	}
	page, _ := obj["page"].(string)
	limit, err := intField(obj, "limit", false)
	if err != nil {
		return 0, nil, err
	}
	preq := protocol.PullRequest{AccountID: req.principal.accountID(), Cursor: cursor, InstallID: installID, AckedInstallSeq: acked,
		Page: page, Limit: int(limit), AuthorizeRead: req.authorizeSyncRead(), Protocol: req.version}
	if preq.SyncStamp, err = stampField(obj); err != nil {
		return 0, nil, err
	}
	if raw, present := obj["reconnect"]; present {
		if preq.Reconnect, _ = raw.(bool); !preq.Reconnect {
			return 0, nil, invalid("reconnect is true when present.")
		}
	}
	if raw, present := obj["pruned_through"]; present {
		// The recovery floor the client last applied (PROTOCOL §17.10):
		// the cut answers it is served follow it.
		p, err := positionField(raw)
		if err != nil {
			return 0, nil, err
		}
		preq.PrunedThrough = &p
	}
	resp, err := req.s.cfg.Protocol.Pull(req.ctx, preq)
	if err != nil {
		return 0, nil, protocolError(err)
	}
	body, err := resp.Body()
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, encodedBody(body), nil
}

func (req *request) snapshot() (int, any, error) {
	obj, err := req.readProtocolBody()
	if err != nil {
		return 0, nil, err
	}
	if err := req.onlyFields(obj, []string{"mode", "cursor", "field_groups", "install_id", "acked_install_seq", "page", "limit", "recovery_id"},
		"since", "keys", "sync_stamp", "chain"); err != nil {
		return 0, nil, err
	}
	installID, acked, err := req.syncCommon(obj)
	if err != nil {
		return 0, nil, err
	}
	// Every mode checks the caller again in the reads that build and serve
	// its view.
	sreq := protocol.SnapshotRequest{AccountID: req.principal.accountID(), InstallID: installID, AckedInstallSeq: acked,
		AuthorizeRead: req.authorizeSyncRead(), Protocol: req.version}
	if sreq.SyncStamp, err = stampField(obj); err != nil {
		return 0, nil, err
	}
	sreq.Mode, _ = obj["mode"].(string)
	sreq.Page, _ = obj["page"].(string)
	switch sreq.Mode {
	case "attach":
		if _, has := obj["cursor"]; has {
			return 0, nil, invalid("A first attachment has no cursor.")
		}
	case "upgrade":
		c, err := cursorField(obj)
		if err != nil {
			return 0, nil, err
		}
		sreq.Cursor = &c
		if groups, ok := obj["field_groups"].([]any); ok {
			for _, g := range groups {
				if s, ok := g.(string); ok {
					sreq.FieldGroups = append(sreq.FieldGroups, s)
				}
			}
		}
	case "state":
		// A state snapshot, full or from a commit the device holds
		// (PROTOCOL §17.11).
		if req.version < protocol.Version2 {
			return 0, nil, invalid("mode is attach, upgrade or recovery.")
		}
		if sreq.Since, sreq.Keys, err = sinceFields(obj); err != nil {
			return 0, nil, err
		}
	case "recovery":
		// PROTOCOL §6.11: opens or resumes the recovery; a cursor the restored log
		// still holds answers the prefix shortcut (PROTOCOL §5).
		sreq.RecoveryID, _ = obj["recovery_id"].(string)
		if !contract.ValidUUID(sreq.RecoveryID) {
			return 0, nil, invalid("A recovery snapshot names its recovery_id.")
		}
		if _, has := obj["cursor"]; has && sreq.Page == "" {
			c, err := cursorField(obj)
			if err != nil {
				return 0, nil, err
			}
			sreq.Cursor = &c
		}
		if raw, present := obj["chain"]; present {
			// The commits the device holds (PROTOCOL §17.14, "The fork").
			if sreq.Chain, err = chainField(raw); err != nil {
				return 0, nil, err
			}
		}
		// Archived content: the credential is also checked again in the
		// transaction that opens the recovery.
		sreq.Authorize = req.authorizeSync()
	default:
		return 0, nil, invalid("mode is attach, upgrade or recovery.")
	}
	if _, has := obj["recovery_id"]; has && sreq.Mode != "recovery" {
		return 0, nil, invalid("recovery_id belongs to a recovery snapshot.")
	}
	if _, has := obj["chain"]; has && sreq.Mode != "recovery" {
		return 0, nil, invalid("chain belongs to a recovery snapshot.")
	}
	limit, err := intField(obj, "limit", false)
	if err != nil {
		return 0, nil, err
	}
	sreq.Limit = int(limit)
	// A view's build runs to its end whether or not its client still waits
	// (PROTOCOL §6.7): its repeat is served from it.
	req.detach()
	resp, err := req.s.cfg.Protocol.Snapshot(req.ctx, sreq)
	if err != nil {
		return 0, nil, protocolError(err)
	}
	if b := resp.Building; b != nil {
		// A protocol-2 snapshot whose view is being materialized (PROTOCOL
		// §17.11): the same request repeated after retry_after.
		return http.StatusAccepted, map[string]any{"building": map[string]any{"done": b.Done, "total": b.Total},
			"retry_after": int64((b.RetryAfter + time.Second - 1) / time.Second)}, nil
	}
	body, err := resp.Body()
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, encodedBody(body), nil
}

// onlyFields is onlyFields for a sync request: the members protocol 2
// adds are known only to a protocol-2 request.
func (req *request) onlyFields(obj map[string]any, allowed []string, version2 ...string) error {
	if req.version >= protocol.Version2 {
		allowed = append(allowed, version2...)
	}
	return onlyFields(obj, allowed...)
}

// stampField is the sync_stamp a request presents (PROTOCOL §17.9), nil
// when absent. A stamp that does not verify counts as absent (§17.8), so
// only its shape is checked here.
func stampField(obj map[string]any) (map[string]any, error) {
	raw, present := obj["sync_stamp"]
	if !present || raw == nil {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, invalid("sync_stamp must be an object.")
	}
	return m, nil
}

// positionField decodes an [epoch, seq] position.
func positionField(raw any) ([2]int64, error) {
	list, ok := raw.([]any)
	if !ok || len(list) != 2 {
		return [2]int64{}, invalid("A position is [epoch, seq].")
	}
	var out [2]int64
	for i, v := range list {
		n, err := intField(map[string]any{"n": v}, "n", true)
		if err != nil {
			return [2]int64{}, invalid("A position is [epoch, seq].")
		}
		out[i] = n
	}
	return out, nil
}

// chainField decodes a recovery snapshot's chain: at most 64 commits
// {seq, digest} (PROTOCOL §17.14).
func chainField(raw any) ([]protocol.ChainCommit, error) {
	bad := invalid("chain is a list of at most 64 {seq, digest}.")
	list, ok := raw.([]any)
	if !ok || len(list) > protocol.MaxForkChain {
		return nil, bad
	}
	out := make([]protocol.ChainCommit, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok || onlyFields(m, "seq", "digest") != nil {
			return nil, bad
		}
		seq, err := intField(m, "seq", true)
		d, _ := m["digest"].(string)
		digest, derr := hex.DecodeString(d)
		if err != nil || derr != nil || len(digest) != 32 || seq < 1 {
			return nil, bad
		}
		out = append(out, protocol.ChainCommit{Seq: seq, Digest: digest})
	}
	return out, nil
}

// sinceFields decodes a state snapshot's since and keys (PROTOCOL §17.11).
func sinceFields(obj map[string]any) (*protocol.Since, []storage.RecordKey, error) {
	var since *protocol.Since
	if raw, present := obj["since"]; present {
		m, ok := raw.(map[string]any)
		if !ok || onlyFields(m, "epoch", "seq", "digest") != nil {
			return nil, nil, invalid("since is {epoch, seq, digest}.")
		}
		epoch, err1 := intField(m, "epoch", true)
		seq, err2 := intField(m, "seq", true)
		d, _ := m["digest"].(string)
		digest, err3 := hex.DecodeString(d)
		if err1 != nil || err2 != nil || err3 != nil || len(digest) != 32 || epoch < 1 {
			return nil, nil, invalid("since is {epoch, seq, digest}.")
		}
		since = &protocol.Since{Epoch: epoch, Seq: seq, Digest: digest}
	}
	var keys []storage.RecordKey
	if raw, present := obj["keys"]; present {
		list, ok := raw.([]any)
		if !ok {
			return nil, nil, invalid("keys is a list of {entity, id, field_group}.")
		}
		for _, item := range list {
			m, ok := item.(map[string]any)
			if !ok || len(m) != 3 {
				return nil, nil, invalid("keys is a list of {entity, id, field_group}.")
			}
			e, ok1 := m["entity"].(string)
			id, ok2 := m["id"].(string)
			g, ok3 := m["field_group"].(string)
			if !ok1 || !ok2 || !ok3 || e == "" || id == "" || g == "" {
				return nil, nil, invalid("keys is a list of {entity, id, field_group}.")
			}
			keys = append(keys, storage.RecordKey{Entity: e, EntityID: id, FieldGroup: g})
		}
	}
	return since, keys, nil
}

// secret serves a feed credential to an installation of its account (PROTOCOL §7.2).
func (req *request) secret() (int, any, error) {
	id := req.r.PathValue("id")
	if !contract.ValidUUID(id) {
		return 0, nil, errNotFound
	}
	v, err := req.s.cfg.Protocol.AuthorizedSecretValue(req.ctx, req.principal.accountID(), id, req.authorizeSyncRead())
	if err != nil {
		return 0, nil, protocolError(err)
	}
	return http.StatusOK, v, nil
}

// validOrigin accepts an origin in the fetcher's normal form (feed.Origin):
// scheme://host:port with an explicit port, lower case, nothing else.
func validOrigin(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.Port() != "" &&
		u.User == nil && u.Path == "" && u.RawQuery == "" && u.Fragment == "" && feed.Origin(u) == s
}
