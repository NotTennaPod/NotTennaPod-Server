package api

import "net/http"

// The service page (PROTOCOL §14): how the server is doing,
// for an administrator's web session only. What it shows is assembled by the
// server's main (version, data directory, backups, keys, refresh, listen
// address and warnings), with no credentials, URL userinfo or tokens.
func (s *Server) serviceRoutes() {
	if s.cfg.Service == nil {
		return
	}
	s.route("/v1/admin/service", endpoint{method: http.MethodGet, auth: authAdmin, handle: (*request).service})
	s.route("/v1/admin/recovery/end", endpoint{method: http.MethodPost, auth: authAdmin, handle: (*request).endRecovery})
}

// POST /v1/admin/recovery/end {account_id} (PROTOCOL §17.14, "Closure"):
// the owner ends an account's recovery after a restore from the service
// page, at any time; the recovery floor moves again once no derivation is
// pending, and the restore checkpoint goes with the last open recovery. 404
// when the account has no open recovery.
func (req *request) endRecovery() (int, any, error) {
	var body struct {
		AccountID string `json:"account_id"`
	}
	if err := req.decode(&body); err != nil {
		return 0, nil, err
	}
	if err := req.checkCaller(); err != nil {
		return 0, nil, err
	}
	ended, err := req.s.cfg.Store.EndRecovery(req.ctx, body.AccountID)
	if err != nil {
		return 0, nil, err
	}
	if !ended {
		return 0, nil, errNotFound
	}
	return http.StatusOK, map[string]any{"account_id": body.AccountID, "ended": true}, nil
}

func (req *request) service() (int, any, error) {
	if _, err := req.query(); err != nil {
		return 0, nil, err
	}
	v, err := req.s.cfg.Service(req.ctx)
	if err != nil {
		return 0, nil, err
	}
	// The administrator is checked again, in a read of its own, before the
	// report goes out.
	if err := req.checkCaller(); err != nil {
		return 0, nil, err
	}
	return http.StatusOK, v, nil
}
