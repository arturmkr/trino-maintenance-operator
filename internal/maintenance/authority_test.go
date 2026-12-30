package maintenance_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/fakes"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/maintenance"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
	"github.com/arturmkr/trino-maintenance-operator/test/volumetest"
)

// Redirect only the TCP connection. The logical URL still determines authority,
// SNI and certificate verification against the httptest server's trusted root.
func coordinatorClient(t *testing.T, srv *httptest.Server, gw *fakes.Gateway) *maintenance.Service {
	t.Helper()
	registry := httptest.NewTLSServer(gw)
	t.Cleanup(registry.Close)
	client, err := gateway.NewHTTPClient(registry.URL, "", gateway.WithHTTPClient(registry.Client()))
	require.NoError(t, err)

	hc := srv.Client()
	hc.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}
	var dir string
	if srv.TLS != nil {
		dir = t.TempDir()
		volumetest.Project(t, dir, map[string]string{"username": "ops", "password": "test-password"})
	}
	tr, err := trino.NewHTTPClient(hc, dir, client)
	require.NoError(t, err)
	return maintenance.NewService(client, tr)
}

func TestCoordinatorAuthority(t *testing.T) {
	for _, tc := range []struct {
		cluster, proxyTo, authority, path string
	}{
		{"https://example.com", "https://example.com:443", "example.com", "/v1/info"},
		{"https://example.com:443", "https://example.com", "example.com", "/v1/info"},
		{"https://example.com:443", "https://example.com:443", "example.com", "/v1/info"},
		{"https://example.com", "https://example.com", "example.com", "/v1/info"},
		{"https://example.com:8443", "https://example.com:8443", "example.com:8443", "/v1/info"},
		{"https://example.com:80", "https://example.com:80", "example.com:80", "/v1/info"},
		{"https://example.com/trino/", "https://example.com:443/trino//", "example.com", "/trino/v1/info"},
		{"https://example.com/a%2Fb:443", "https://example.com:443/a%2Fb:443", "example.com", "/a%2Fb:443/v1/info"},
		{"https://127.0.0.1", "https://127.0.0.1:443", "127.0.0.1", "/v1/info"},
		{"https://[::1]", "https://[::1]:443", "[::1]", "/v1/info"},
		{"https://[::1]:8443", "https://[::1]:8443", "[::1]:8443", "/v1/info"},
		{"http://example.com:80", "http://example.com", "example.com", "/v1/info"},
		{"http://example.com:443", "http://example.com:443", "example.com:443", "/v1/info"},
		{"http://example.com:8080", "http://example.com:8080", "example.com:8080", "/v1/info"},
	} {
		t.Run(tc.cluster+" via "+tc.proxyTo, func(t *testing.T) {
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Host != tc.authority || r.URL.EscapedPath() != tc.path {
					t.Errorf("unexpected authority or path: %s %s", r.Host, r.URL.EscapedPath())
					http.NotFound(w, r)
					return
				}
				if r.TLS == nil && r.Header.Get("Authorization") != "" {
					t.Error("unexpected credentials on anonymous request")
				}
				_, _ = w.Write([]byte(`{"coordinator":true,"starting":false}`))
			}))
			if strings.HasPrefix(tc.cluster, "https://") {
				srv.StartTLS()
			} else {
				srv.Start()
			}
			defer srv.Close()
			gw := fakes.NewGateway(gateway.Backend{Name: "one", ProxyTo: tc.proxyTo})
			s := coordinatorClient(t, srv, gw)
			require.NoError(t, s.Healthy(t.Context(), trino.Coordinator{URL: tc.cluster}))
		})
	}
}

func TestDefaultPortDuringMaintenance(t *testing.T) {
	for name, proto := range map[string]int{"HTTP1.1": 1, "HTTP2": 2} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			co := fakes.NewCoordinator("484")
			co.Username, co.Password = "ops", "test-password"
			co.SetQueries(1, 0)
			var notFound atomic.Bool
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != proto || r.TLS.ServerName != "example.com" {
					t.Errorf("unexpected protocol or SNI: %s %q", r.Proto, r.TLS.ServerName)
				}
				if r.Host != "example.com" || notFound.Load() {
					http.NotFound(w, r)
					return
				}
				co.ServeHTTP(w, r)
			}))
			srv.EnableHTTP2 = proto == 2
			srv.StartTLS()
			defer srv.Close()

			route := gateway.Backend{Name: "cell01/general2", ProxyTo: "https://example.com:443", Active: true, Status: "HEALTHY"}
			gw := fakes.NewGateway(route)
			s := coordinatorClient(t, srv, gw)
			target := trino.Coordinator{URL: "https://example.com"}
			gw.Set(gateway.Backend{Name: route.Name, ProxyTo: "https://example.com:8443"})
			require.ErrorContains(t, s.Healthy(ctx, trino.Coordinator{URL: "https://example.com:9443"}), "untrusted")
			gw.Set(route)
			view, err := s.Inspect(ctx, target.URL)
			require.NoError(t, err)
			original := view.Receipt()
			require.Equal(t, api.PhaseDraining, s.Drain(ctx, target, view, false).Phase)
			view, err = s.Inspect(ctx, target.URL)
			require.NoError(t, err)
			require.True(t, view.Offline())
			require.Equal(t, route.ProxyTo, view.Routes[0].ProxyTo)
			busy := s.Drain(ctx, target, view, false)
			require.Equal(t, api.PhaseDraining, busy.Phase)
			require.NotNil(t, busy.Stats, busy.Message)
			require.Equal(t, int64(1), busy.Stats.Running)

			co.SetQueries(0, 0)
			notFound.Store(true)
			failed := s.Drain(ctx, target, view, true)
			require.Equal(t, api.PhaseDraining, failed.Phase)
			require.Contains(t, failed.Message, "404")
			notFound.Store(false)
			require.Equal(t, api.PhaseDrained, s.Drain(ctx, target, view, false).Phase)

			notFound.Store(true)
			require.ErrorContains(t, s.Healthy(ctx, target), "404")
			require.False(t, gw.IsActive(route.Name))
			notFound.Store(false)
			require.NoError(t, s.Healthy(ctx, target))
			require.Equal(t, api.PhaseResuming, s.Resume(ctx, view, original).Phase)
			view, err = s.Inspect(ctx, target.URL)
			require.NoError(t, err)
			require.Equal(t, api.PhaseCompleted, s.Resume(ctx, view, original).Phase)
			require.Equal(t, []gateway.Backend{route}, view.Routes)
		})
	}
}
