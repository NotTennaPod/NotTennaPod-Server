package feed

import (
	"errors"
	"slices"
	"testing"
)

// A secret's credentials (PROTOCOL §9.4): its approved origins as stored,
// an explicit empty list approving none; without the list, only the origin
// of the URL the person had set with the secret, and none when it cannot be
// read or has no host. A failure to read that URL gives no credentials.
func TestSecretCredentials(t *testing.T) {
	set := func(raw string) func() (string, error) { return func() (string, error) { return raw, nil } }
	for _, c := range []struct {
		name    string
		value   map[string]any
		setURL  func() (string, error)
		origins []string // nil: none
	}{
		{"approved", map[string]any{"username": "u", "password": "p", "approved_origins": []any{"https://a.example:443", 7, "http://b.example:8080"}},
			set("https://moved.example/feed"), []string{"https://a.example:443", "http://b.example:8080"}},
		{"explicitly none", map[string]any{"username": "u", "password": "p", "approved_origins": []any{}}, set("https://feed.example/feed"), []string{}},
		{"the URL set with the secret", map[string]any{"username": "u", "password": "p"}, set("HTTPS://Feed.Example/feed?x=1"), []string{"https://feed.example:443"}},
		{"a URL without a host", map[string]any{"username": "u", "password": "p"}, set("/feed"), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := SecretCredentials("s1", c.value, c.setURL)
			if err != nil || got == nil || got.Username != "u" || got.Password != "p" || got.Revision != "s1" {
				t.Fatalf("%+v %v", got, err)
			}
			if (got.ApprovedOrigins == nil) != (c.origins == nil) || !slices.Equal(got.ApprovedOrigins, c.origins) {
				t.Errorf("approved origins %#v, want %#v", got.ApprovedOrigins, c.origins)
			}
		})
	}
	failed := errors.New("storage unavailable")
	if got, err := SecretCredentials("s1", map[string]any{"username": "u", "password": "p"}, func() (string, error) { return "https://feed.example/", failed }); got != nil || !errors.Is(err, failed) {
		t.Errorf("a failed lookup of the URL: %+v %v", got, err)
	}
	called := false
	if _, err := SecretCredentials("s1", map[string]any{"approved_origins": []any{}}, func() (string, error) { called = true; return "", nil }); err != nil || called {
		t.Errorf("approved origins stored, yet the URL was read: %v %v", called, err)
	}
}
