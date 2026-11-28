package feed

import (
	"context"
	"net/http"
	"net/url"
)

// MediaRequest is one request for an episode's media or one of its metadata
// assets (PROTOCOL §13): a GET or HEAD that follows the fetch rules of
// PROTOCOL §9.2 on every hop.
type MediaRequest struct {
	Method      string // GET (the default) or HEAD
	URL         string
	Range       string // the Range header to send, if any
	IfRange     string // the If-Range header to send (a strong ETag), if any
	Credentials *Credentials
}

// OpenMedia sends req and returns the first response that is not a
// redirect, with its body open for the caller to close, and the URL that
// answered. It follows redirects by the feed fetch's rules (follow: at most
// 20, a usable Location, a URL of at most 16 KiB, the first one included);
// loopback and unspecified destinations are refused after DNS resolution on
// every hop; credentials go only to their approved origins, after a 401 as
// Android sends them; the server's User-Agent is sent and nothing of the
// browser's request but the Range and If-Range the caller names. It asks for
// the identity encoding. A transport failure or an unusable redirect is a
// *FetchError; any other status is the caller's (StatusError labels it).
// There is no total time limit (media streams are long); the first byte is
// limited as for feeds.
func (f *Fetcher) OpenMedia(ctx context.Context, req MediaRequest) (*http.Response, *url.URL, error) {
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	cur, err := requestURL(req.URL)
	if err != nil {
		return nil, nil, &FetchError{Label: "io", Detail: "invalid media URL"}
	}
	return follow(ctx, cur, req.Credentials, func(u *url.URL, auth string) (*http.Response, error) {
		r, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
		if err != nil {
			return nil, err
		}
		r.Header.Set("User-Agent", userAgent)
		r.Header.Set("Accept-Encoding", "identity")
		if req.Range != "" {
			r.Header.Set("Range", req.Range)
		}
		if req.IfRange != "" {
			r.Header.Set("If-Range", req.IfRange)
		}
		if auth != "" {
			r.Header.Set("Authorization", auth)
		}
		return f.client.Do(r)
	}, nil)
}
