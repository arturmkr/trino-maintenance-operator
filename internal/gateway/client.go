// Package gateway is a minimal client for the Trino Gateway backend API
// (https://trinodb.github.io/trino-gateway/gateway-api/).
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/arturmkr/trino-maintenance-operator/internal/credentials"
)

// Backend is one Gateway route. Several routes can have the same ProxyTo.
type Backend struct {
	Name    string `json:"name"`
	ProxyTo string `json:"proxyTo"`
	Active  bool   `json:"active"`
	Status  string `json:"status"`
}

// Client is the subset of the Trino Gateway API the operator needs.
type Client interface {
	// ListBackends returns every backend known to the gateway, active or not.
	ListBackends(ctx context.Context) ([]Backend, error)
	// SetActive changes admission of new queries for one observed registration.
	SetActive(ctx context.Context, backend Backend, active bool) error
}

// Error is returned for non-2xx gateway responses.
type Error struct {
	StatusCode int
}

func (e *Error) Error() string {
	return fmt.Sprintf("trino gateway returned HTTP %d", e.StatusCode)
}

// HTTPClient talks to a Trino Gateway over HTTP.
type HTTPClient struct {
	baseURL  string
	username string
	creds    credentials.Source
	http     *http.Client
}

// Option customises an HTTPClient.
type Option func(*HTTPClient)

// WithHTTPClient replaces the underlying *http.Client.
func WithHTTPClient(c *http.Client) Option { return func(h *HTTPClient) { h.http = c } }

// WithUsername supplies a non-sensitive Basic username for a password-only volume.
func WithUsername(username string) Option { return func(h *HTTPClient) { h.username = username } }

// NewHTTPClient creates a client for the gateway at baseURL (scheme + host[:port]).
func NewHTTPClient(baseURL, credentialsDir string, opts ...Option) (*HTTPClient, error) {
	c := &HTTPClient{baseURL: baseURL}
	for _, o := range opts {
		o(c)
	}
	creds, err := credentials.Gateway(credentialsDir, baseURL, c.username)
	if err != nil {
		return nil, err
	}
	c.creds = creds
	c.http = credentials.HTTPClient(c.http)
	return c, nil
}

// Secure reports whether Gateway registrations come from an HTTPS endpoint.
func (c *HTTPClient) Secure() bool {
	return c != nil && strings.HasPrefix(strings.ToLower(c.baseURL), "https://")
}

// ResolveCoordinator returns the actual registered address, including when the
// backend is OFF for maintenance. A CR alone never supplies the request target.
func (c *HTTPClient) ResolveCoordinator(ctx context.Context, raw string) (string, error) {
	routes, err := CoordinatorRoutes(ctx, c, raw)
	if err != nil {
		return "", err
	}
	return routes[0].ProxyTo, nil
}

func coordinatorKey(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, "?#") {
		return "", errors.New("expected an HTTP(S) coordinator URL without credentials, query or fragment")
	}
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	return u.Scheme + "://" + net.JoinHostPort(strings.ToLower(u.Hostname()), port) + strings.TrimRight(u.EscapedPath(), "/"), nil
}

// SameCoordinator compares endpoint identities without resolving DNS aliases.
func SameCoordinator(a, b string) bool {
	left, err := coordinatorKey(a)
	if err != nil {
		return false
	}
	right, err := coordinatorKey(b)
	return err == nil && left == right
}

// CoordinatorRoutes uses the same identity rules for maintenance and credential delivery.
func CoordinatorRoutes(ctx context.Context, gw Client, raw string) ([]Backend, error) {
	endpoint, err := coordinatorKey(raw)
	if err != nil {
		return nil, err
	}
	backends, err := gw.ListBackends(ctx)
	if err != nil {
		return nil, err
	}
	var routes []Backend
	for _, route := range backends {
		key, err := coordinatorKey(route.ProxyTo)
		if err != nil {
			return nil, fmt.Errorf("invalid address on Gateway route %q: %w", route.Name, err)
		}
		if key == endpoint {
			routes = append(routes, route)
		}
	}
	if len(routes) == 0 {
		return nil, fmt.Errorf("no Gateway route points to coordinator %s", endpoint)
	}
	return routes, nil
}

func (c *HTTPClient) ListBackends(ctx context.Context) ([]Backend, error) {
	// /gateway/backend/all only returns administrative configuration. This
	// read-only WebApp call also reports the Gateway monitor's routing health.
	body, err := c.do(ctx, http.MethodPost, "/webapp/getAllBackends", strings.NewReader("{}"))
	if err != nil {
		return nil, err
	}
	var result struct {
		Code int
		Data []struct {
			Backend
			Active *bool `json:"active"`
		}
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, errors.New("invalid trino gateway backend list")
	}
	if result.Code != http.StatusOK || result.Data == nil {
		return nil, fmt.Errorf("invalid Gateway backend snapshot (code %d)", result.Code)
	}
	seen := map[string]bool{}
	backends := make([]Backend, 0, len(result.Data))
	for _, row := range result.Data {
		if row.Name == "" || row.ProxyTo == "" || seen[row.Name] || row.Active == nil {
			return nil, fmt.Errorf("incomplete or duplicate Gateway backend %q", row.Name)
		}
		row.Backend.Active = *row.Active
		backends = append(backends, row.Backend)
		seen[row.Name] = true
	}
	return backends, nil
}

func (c *HTTPClient) SetActive(ctx context.Context, backend Backend, active bool) error {
	if strings.Contains(backend.Name, "/") {
		return c.setEntityActive(ctx, backend, active)
	}
	action := "deactivate"
	if active {
		action = "activate"
	}
	_, err := c.do(ctx, http.MethodPost, "/gateway/backend/"+action+"/"+url.PathEscape(backend.Name), nil)
	return err
}

// Slash-containing names cannot reliably travel in a path parameter. Read the
// writable configuration, not the monitor view, so a full-row update preserves
// opaque configuration fields (including tags) and never posts health counters.
func (c *HTTPClient) setEntityActive(ctx context.Context, expected Backend, active bool) error {
	body, err := c.do(ctx, http.MethodGet, "/entity/GATEWAY_BACKEND", nil)
	if err != nil {
		return err
	}
	var configs []json.RawMessage
	if err := json.Unmarshal(body, &configs); err != nil {
		return errors.New("invalid Gateway configuration")
	}
	var match json.RawMessage
	var current bool
	for _, raw := range configs {
		var cfg struct {
			Backend
			Active *bool `json:"active"`
		}
		if err := json.Unmarshal(raw, &cfg); err != nil || cfg.Name == "" {
			return fmt.Errorf("invalid Gateway backend configuration")
		}
		if cfg.Name != expected.Name {
			continue
		}
		if match != nil || cfg.ProxyTo != expected.ProxyTo || cfg.Active == nil {
			return fmt.Errorf("ambiguous or changed Gateway configuration for %q", expected.Name)
		}
		match = raw
		current = *cfg.Active
	}
	if match == nil {
		return fmt.Errorf("missing Gateway configuration for %q", expected.Name)
	}
	if current == active {
		return nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(match, &fields); err != nil {
		return err
	}
	fields["active"] = json.RawMessage(strconv.FormatBool(active))
	data, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	_, err = c.do(ctx, http.MethodPost, "/entity?entityType=GATEWAY_BACKEND", bytes.NewReader(data))
	return err
}

func (c *HTTPClient) do(ctx context.Context, method, path string, body io.Reader) ([]byte, error) {
	req, err := c.creds.Request(ctx, method, c.baseURL, path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("trino gateway HTTP request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, &Error{StatusCode: resp.StatusCode}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, errors.New("could not read trino gateway response")
	}
	return data, nil
}

// FindBackend returns the backend with the given name, or false.
func FindBackend(backends []Backend, name string) (Backend, bool) {
	for _, b := range backends {
		if b.Name == name {
			return b, true
		}
	}
	return Backend{}, false
}

// IsNotFound reports whether err is a gateway 404.
func IsNotFound(err error) bool {
	var ge *Error
	return errors.As(err, &ge) && ge.StatusCode == http.StatusNotFound
}
