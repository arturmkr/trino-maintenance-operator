// Package credentials reads Kubernetes Secret volumes for outgoing HTTP requests.
package credentials

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Source stores configuration only, never the contents of the Secret.
type Source struct {
	dir            string
	gateway        bool
	staticUsername string
	allowed        map[string]bool
}

func Gateway(dir, base, username string) (Source, error) {
	if username != "" && dir == "" {
		return Source{}, errors.New("Gateway username requires a password Secret")
	}
	return newSource(Source{dir: dir, gateway: true, staticUsername: username}, []string{base})
}

func Coordinator(dir string, allowed []string) (Source, error) {
	if dir != "" && len(allowed) == 0 {
		return Source{}, errors.New("coordinator authentication requires explicitly allowed HTTPS URLs")
	}
	if dir == "" && len(allowed) != 0 {
		return Source{}, errors.New("coordinator URLs were configured without a credential volume")
	}
	return newSource(Source{dir: dir}, allowed)
}

func newSource(s Source, bases []string) (Source, error) {
	s.allowed = make(map[string]bool)
	for _, base := range bases {
		if !validBase(base, s.dir != "") {
			return Source{}, errors.New("invalid endpoint; authentication requires an HTTPS base URL")
		}
		s.allowed[strings.TrimRight(base, "/")] = true
	}
	if s.dir != "" {
		if _, err := s.load(); err != nil {
			return Source{}, err
		}
	}
	return s, nil
}

func validBase(base string, secure bool) bool {
	u, err := url.Parse(base)
	return err == nil && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(base, "?#") &&
		(u.Scheme == "https" || (!secure && u.Scheme == "http"))
}

// HTTPClient preserves the configured transport (including custom roots) but
// never follows redirects, even to a different path on the same host.
func HTTPClient(hc *http.Client) *http.Client {
	if hc == nil {
		hc = &http.Client{Timeout: 15 * time.Second}
	}
	c := *hc
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}

func (s Source) Request(ctx context.Context, method, base, path string, body io.Reader) (*http.Request, error) {
	base = strings.TrimRight(base, "/")
	if !validBase(base, s.dir != "") || (s.dir != "" && !s.allowed[base]) {
		return nil, errors.New("untrusted endpoint; refusing request")
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return nil, errors.New("invalid HTTP request")
	}
	if s.dir == "" {
		return req, nil
	}
	values, err := s.load()
	if err != nil {
		return nil, err
	}
	if values.token != "" {
		req.Header.Set("Authorization", "Bearer "+values.token)
	} else {
		req.SetBasicAuth(values.username, values.password)
		if !s.gateway {
			req.Header.Set("X-Trino-User", values.username)
		}
	}
	return req, nil
}

type values struct{ username, password, token string }

var bearer = regexp.MustCompile(`^[a-zA-Z0-9._~+/-]+=*$`)

func (s Source) load() (values, error) {
	// Kubelet swaps ..data atomically. Pin that directory, not the per-key
	// symlinks. If kubelet removes the old keys mid-read, fail this request.
	root, err := os.OpenRoot(filepath.Join(s.dir, "..data"))
	if err != nil {
		return values{}, errors.New("credential volume unavailable")
	}
	defer func() { _ = root.Close() }()
	v := values{username: s.staticUsername}
	for key, dest := range map[string]*string{"username": &v.username, "password": &v.password, "token": &v.token} {
		b, err := root.ReadFile(key)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return values{}, errors.New("could not read credential volume")
		}
		if key == "username" && s.staticUsername != "" {
			return values{}, errors.New("Gateway username cannot also be supplied by the Secret")
		}
		value := string(b)
		if !utf8.Valid(b) || strings.TrimSpace(value) == "" || strings.IndexFunc(value, unicode.IsControl) >= 0 {
			return values{}, errors.New("invalid credential value")
		}
		*dest = value
	}
	if v.token != "" {
		if !s.gateway || v.username != "" || v.password != "" || !bearer.MatchString(v.token) {
			return values{}, errors.New("invalid or conflicting token configuration")
		}
	} else if v.username == "" || v.password == "" || !utf8.ValidString(v.username) ||
		strings.IndexFunc(v.username, unicode.IsControl) >= 0 || strings.Contains(v.username, ":") ||
		strings.TrimSpace(v.username) != v.username {
		return values{}, errors.New("invalid or incomplete basic authentication configuration")
	}
	return v, nil
}
