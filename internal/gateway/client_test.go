package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/arturmkr/trino-maintenance-operator/internal/fakes"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/test/volumetest"
)

func newTestGateway(t *testing.T, fg *fakes.Gateway, dir string) *gateway.HTTPClient {
	t.Helper()
	srv := httptest.NewTLSServer(fg)
	t.Cleanup(srv.Close)
	c, err := gateway.NewHTTPClient(srv.URL+"/", dir, gateway.WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNewHTTPClient_RejectsInvalidURL(t *testing.T) {
	for _, u := range []string{"", "not-a-url", "localhost:8080"} {
		if _, err := gateway.NewHTTPClient(u, ""); err == nil {
			t.Fatalf("expected error for %q", u)
		}
	}
}

func TestListActivateDeactivate(t *testing.T) {
	fg := fakes.NewGateway(
		gateway.Backend{Name: "general-1", ProxyTo: "http://g1:8080", Active: true},
		gateway.Backend{Name: "general-2", ProxyTo: "http://g2:8080", Active: true},
	)
	c := newTestGateway(t, fg, "")
	ctx := context.Background()

	backends, err := c.ListBackends(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(backends) != 2 {
		t.Fatalf("got %d backends", len(backends))
	}
	b, ok := gateway.FindBackend(backends, "general-2")
	if !ok || !b.Active || b.ProxyTo != "http://g2:8080" {
		t.Fatalf("unexpected backend %+v", b)
	}

	b, _ = fg.Get("general-1")
	if err := c.SetActive(ctx, b, false); err != nil {
		t.Fatal(err)
	}
	if fg.IsActive("general-1") {
		t.Fatal("general-1 should be inactive")
	}
	b, _ = fg.Get("general-1")
	if err := c.SetActive(ctx, b, true); err != nil {
		t.Fatal(err)
	}
	if !fg.IsActive("general-1") {
		t.Fatal("general-1 should be active")
	}
}

func TestErrors(t *testing.T) {
	fg := fakes.NewGateway()
	c := newTestGateway(t, fg, "")

	err := c.SetActive(context.Background(), gateway.Backend{Name: "missing"}, false)
	var ge *gateway.Error
	if !errors.As(err, &ge) || ge.StatusCode != http.StatusNotFound || !gateway.IsNotFound(err) {
		t.Fatalf("expected 404 gateway error, got %v", err)
	}

	fg.SetFail(true)
	_, err = c.ListBackends(context.Background())
	if !errors.As(err, &ge) || ge.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 gateway error, got %v", err)
	}
}

func TestRejectIncompleteGatewayInventory(t *testing.T) {
	const route = `{"name":"one","proxyTo":"https://one:443","active":true}`
	for name, rows := range map[string]string{
		"missing active": `{"name":"one","proxyTo":"https://one"}`,
		"string active":  `{"name":"one","proxyTo":"https://one","active":"false"}`,
		"missing URL":    `{"name":"one","active":false}`,
		"duplicate name": route + "," + route,
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"code":200,"data":[` + rows + `]}`))
			}))
			defer srv.Close()
			c, err := gateway.NewHTTPClient(srv.URL, "")
			require.NoError(t, err)
			backends, err := c.ListBackends(t.Context())
			require.Error(t, err)
			require.Empty(t, backends)
		})
	}
}

func TestSlashRouteUpdatePreservesConfiguration(t *testing.T) {
	const active = `{"name":"cell/one","routingGroup":"ad/hoc","proxyTo":"https://one:443","tags":["gold"],"externalUrl":"https://ui","extra":{"key":7},"active":true}`
	inactive := strings.Replace(active, `"active":true`, `"active":false`, 1)
	var writes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET /entity/GATEWAY_BACKEND":
			current := active
			if writes.Load() == 1 {
				current = inactive
			}
			_, _ = w.Write([]byte("[" + current + "]"))
		case "POST /entity?entityType=GATEWAY_BACKEND":
			want := inactive
			if writes.Add(1) == 2 {
				want = active
			}
			var payload json.RawMessage
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload))
			assert.JSONEq(t, want, string(payload))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
	}))
	t.Cleanup(srv.Close)
	c, err := gateway.NewHTTPClient(srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	b := gateway.Backend{Name: "cell/one", ProxyTo: "https://one:443", Active: true}
	require.NoError(t, c.SetActive(t.Context(), b, false))
	b.Active = false
	require.NoError(t, c.SetActive(t.Context(), b, true))
	require.Equal(t, int32(2), writes.Load())
	b.ProxyTo = "http://different"
	require.Error(t, c.SetActive(t.Context(), b, false))
	require.Equal(t, int32(2), writes.Load())
}

func TestBasicAuth(t *testing.T) {
	fg := fakes.NewGateway(gateway.Backend{Name: "general-1", ProxyTo: "http://one", Active: true})
	fg.Username, fg.Password = "api", "secret"

	unauth := newTestGateway(t, fg, "")
	if _, err := unauth.ListBackends(context.Background()); err == nil {
		t.Fatal("expected 401 without credentials")
	}

	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"username": "api", "password": "secret"})
	auth := newTestGateway(t, fg, dir)
	if _, err := auth.ListBackends(context.Background()); err != nil {
		t.Fatalf("expected success with credentials: %v", err)
	}
}

func TestStaticUsernameAndPasswordRotation(t *testing.T) {
	fg := fakes.NewGateway()
	fg.Username, fg.Password = "admin", "current"
	srv := httptest.NewTLSServer(fg)
	defer srv.Close()

	dir := t.TempDir()
	// Kubernetes maps admin_password to password via secret.items.
	volumetest.Project(t, dir, map[string]string{"password": "expired"})
	c, err := gateway.NewHTTPClient(srv.URL, dir, gateway.WithHTTPClient(srv.Client()), gateway.WithUsername("admin"))
	require.NoError(t, err)
	_, err = c.ListBackends(t.Context())
	require.ErrorContains(t, err, "401")
	volumetest.Project(t, dir, map[string]string{"password": "current"})
	_, err = c.ListBackends(t.Context())
	require.NoError(t, err)

	for _, data := range []map[string]string{
		{}, {"password": ""}, {"password": "current", "username": "admin"}, {"token": "jwt"},
	} {
		volumetest.Project(t, dir, data)
		_, err = c.ListBackends(t.Context())
		require.Error(t, err)
	}
	require.Len(t, fg.Calls(), 2, "invalid projections must fail before sending a request")
}

func TestInvalidStaticUsername(t *testing.T) {
	const url = "https://gateway.example.com"
	_, err := gateway.NewHTTPClient(url, "", gateway.WithUsername("admin"))
	require.Error(t, err)
	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"password": "valid"})
	for _, user := range []string{" ", " admin", "admin ", "bad:user", "bad\nuser", "\xff"} {
		_, err := gateway.NewHTTPClient(url, dir, gateway.WithUsername(user))
		require.Error(t, err)
	}
}

func TestBearerToken(t *testing.T) {
	var got string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"code":200,"data":[]}`))
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"token": "jwt-token"})
	c, err := gateway.NewHTTPClient(srv.URL, dir, gateway.WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListBackends(context.Background()); err != nil {
		t.Fatal(err)
	}
	require.Equal(t, "Bearer jwt-token", got)
	volumetest.Project(t, dir, map[string]string{"token": "rotated"})
	_, err = c.ListBackends(t.Context())
	require.NoError(t, err)
	require.Equal(t, "Bearer rotated", got)
}

func TestGatewayRejectsUnsafeTransportAndRedactsResponses(t *testing.T) {
	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"token": "private-token"})
	_, err := gateway.NewHTTPClient("http://gateway", dir)
	require.Error(t, err)
	_, err = gateway.NewHTTPClient("https://private-token@gateway", dir)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "private-token")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, r.Header.Get("Authorization"), http.StatusUnauthorized)
	}))
	defer srv.Close()
	c, err := gateway.NewHTTPClient(srv.URL, dir, gateway.WithHTTPClient(srv.Client()))
	require.NoError(t, err)
	_, err = c.ListBackends(t.Context())
	require.ErrorContains(t, err, "401")
	require.NotContains(t, err.Error(), "private-token")
}
