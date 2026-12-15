package api

import (
	"errors"
	"net/http"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/export"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The library export (PROTOCOL §11.7): the account's own web session, bound
// to its web installation, starts an export of its library as an Android
// database backup or as OPML, polls it and downloads the file.

func (s *Server) exportRoutes() {
	s.route("/v1/export", endpoint{method: http.MethodPost, auth: authRead, handle: (*request).startExport})
	s.route("/v1/export/{id}", endpoint{method: http.MethodGet, auth: authRead, handle: (*request).getExport})
	s.route("/v1/export/{id}/file", endpoint{method: http.MethodGet, auth: authRead, handle: (*request).exportFile})
}

var (
	errExportExpired  = fail(http.StatusGone, "export_expired", "This export has expired. Export again.")
	errExportReplaced = fail(http.StatusGone, "export_expired", "A newer export replaced this one. Export again.")
	errExportGone     = fail(http.StatusNotFound, "not_found", "This export no longer exists. Export again.")
	errExportNotReady = fail(http.StatusNotFound, "not_found", "This export has no file to download.")
)

func exportError(err error) error {
	var busy *export.BusyError
	switch {
	case errors.As(err, &busy):
		return &apiError{status: http.StatusConflict, code: "export_busy", message: "Another export of this account is being made.",
			retryAfter: 2 * time.Second, extra: map[string]any{"export": busy.Export}}
	case errors.Is(err, export.ErrServerBusy):
		return &apiError{status: http.StatusServiceUnavailable, code: "server_busy", message: "The server is busy making other exports; try again shortly.",
			retryAfter: 5 * time.Second}
	case errors.Is(err, export.ErrStopped):
		return &apiError{status: http.StatusServiceUnavailable, code: "server_busy", message: "The server is shutting down. Try again once it is back.",
			retryAfter: 5 * time.Second}
	case errors.Is(err, export.ErrNotFound):
		return errExportGone
	case errors.Is(err, export.ErrNotReady):
		return errExportNotReady
	case errors.Is(err, export.ErrReplaced):
		return errExportReplaced
	case errors.Is(err, export.ErrExpired):
		return errExportExpired
	}
	return err
}

func (req *request) exports() (*export.Jobs, error) {
	if req.s.cfg.Exports == nil {
		return nil, errNotFound
	}
	return req.s.cfg.Exports, nil
}

func (req *request) startExport() (int, any, error) {
	jobs, err := req.exports()
	if err != nil {
		return 0, nil, err
	}
	var body struct {
		Kind   string `json:"kind"`
		Offset *int   `json:"utc_offset_minutes"`
	}
	if err := req.decode(&body); err != nil {
		return 0, nil, err
	}
	if body.Kind != export.KindDatabase && body.Kind != export.KindOPML {
		return 0, nil, invalid(`kind must be "android_db" or "opml".`)
	}
	offset := 0
	if body.Offset != nil {
		offset = *body.Offset
	}
	if offset < -export.MaxOffsetMinutes || offset > export.MaxOffsetMinutes {
		return 0, nil, invalid("utc_offset_minutes must be from -840 to 840.")
	}
	// The account's head, read after the request arrived: a building job
	// is shared only when its snapshot is at this head.
	account := req.principal.accountID()
	var head storage.Head
	if err := req.read(func(r *storage.ReadTx) error {
		var err error
		head, err = r.Account(account).Head()
		return err
	}); err != nil {
		return 0, nil, err
	}
	st, err := jobs.StartExport(account, body.Kind, offset, head)
	if err != nil {
		return 0, nil, exportError(err)
	}
	return http.StatusOK, map[string]any{"export": st}, nil
}

func (req *request) getExport() (int, any, error) {
	jobs, err := req.exports()
	if err != nil {
		return 0, nil, err
	}
	if _, err := req.query(); err != nil {
		return 0, nil, err
	}
	if err := req.checkCaller(); err != nil {
		return 0, nil, err
	}
	st, err := jobs.Get(req.principal.accountID(), req.r.PathValue("id"))
	if err != nil {
		return 0, nil, exportError(err)
	}
	return http.StatusOK, map[string]any{"export": st}, nil
}

var exportTypes = map[string]string{export.KindDatabase: "application/x-sqlite3", export.KindOPML: "text/x-opml"}

// exportFile serves a ready file with Range requests; each write renews the
// write deadline, as media streams do, so a slow download is never cut.
func (req *request) exportFile() (int, any, error) {
	jobs, err := req.exports()
	if err != nil {
		return 0, nil, err
	}
	if _, err := req.query(); err != nil {
		return 0, nil, err
	}
	if err := req.checkCaller(); err != nil {
		return 0, nil, err
	}
	f, st, err := jobs.OpenFile(req.principal.accountID(), req.r.PathValue("id"))
	if err != nil {
		return 0, nil, exportError(err)
	}
	defer f.Close()
	h := req.w.Header()
	h.Set("Content-Type", exportTypes[st.Kind])
	h.Set("Content-Disposition", `attachment; filename="`+st.FileName+`"`)
	h.Set("Cache-Control", "no-store")
	h.Set("ETag", `"`+st.ExportID+`"`)
	var modified time.Time
	if fi, err := f.Stat(); err == nil {
		modified = fi.ModTime()
	}
	w := &renewingWriter{ResponseWriter: req.w, rc: http.NewResponseController(req.w)}
	http.ServeContent(w, req.r, "", modified, f)
	return 0, streamed{}, nil
}

// renewingWriter renews the write deadline before every write.
type renewingWriter struct {
	http.ResponseWriter
	rc *http.ResponseController
}

func (w *renewingWriter) Write(p []byte) (int, error) {
	_ = w.rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout))
	return w.ResponseWriter.Write(p)
}
