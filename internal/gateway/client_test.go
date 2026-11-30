package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arturmkr/trino-maintenance-operator/internal/fakes"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
)

func newTestGateway(t *testing.T, fg *fakes.Gateway, creds gateway.Credentials) *gateway.HTTPClient {
	t.Helper()
	srv := httptest.NewServer(fg)
	t.Cleanup(srv.Close)
	c, err := gateway.NewHTTPClient(srv.URL+"/", creds)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNewHTTPClient_RejectsInvalidURL(t *testing.T) {
	for _, u := range []string{"", "not-a-url", "localhost:8080"} {
		if _, err := gateway.NewHTTPClient(u, gateway.Credentials{}); err == nil {
			t.Fatalf("expected error for %q", u)
		}
	}
}

func TestListActivateDeactivate(t *testing.T) {
	fg := fakes.NewGateway(
		gateway.Backend{Name: "general-1", ProxyTo: "http://g1:8080", Active: true},
		gateway.Backend{Name: "general-2", ProxyTo: "http://g2:8080", Active: true},
	)
	c := newTestGateway(t, fg, gateway.Credentials{})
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
	c := newTestGateway(t, fg, gateway.Credentials{})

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

func TestSlashRouteUpdatePreservesConfiguration(t *testing.T) {
	writes := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET /entity/GATEWAY_BACKEND":
			_, _ = w.Write([]byte(`[{"name":"cell/one","routingGroup":"ad/hoc","proxyTo":"http://one","active":true,"tags":["gold"],"externalUrl":"https://ui","extra":{"key":7}}]`))
		case "POST /entity?entityType=GATEWAY_BACKEND":
			writes++
			var fields map[string]json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&fields); err != nil || string(fields["active"]) != "false" || string(fields["routingGroup"]) != `"ad/hoc"` || string(fields["tags"]) != `["gold"]` || string(fields["externalUrl"]) != `"https://ui"` || string(fields["extra"]) != `{"key":7}` {
				t.Errorf("lost route configuration: %s (%v)", fields, err)
			}
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
	}))
	t.Cleanup(srv.Close)
	c, err := gateway.NewHTTPClient(srv.URL, gateway.Credentials{})
	if err != nil {
		t.Fatal(err)
	}
	b := gateway.Backend{Name: "cell/one", ProxyTo: "http://one", Active: true}
	if err := c.SetActive(t.Context(), b, false); err != nil {
		t.Fatal(err)
	}
	b.ProxyTo = "http://different"
	if err := c.SetActive(t.Context(), b, false); err == nil || writes != 1 {
		t.Fatalf("changed endpoint accepted: %v, %d writes", err, writes)
	}
}

func TestBasicAuth(t *testing.T) {
	fg := fakes.NewGateway(gateway.Backend{Name: "general-1", ProxyTo: "http://one", Active: true})
	fg.Username, fg.Password = "api", "secret"

	unauth := newTestGateway(t, fg, gateway.Credentials{})
	if _, err := unauth.ListBackends(context.Background()); err == nil {
		t.Fatal("expected 401 without credentials")
	}

	auth := newTestGateway(t, fg, gateway.Credentials{Username: "api", Password: "secret"})
	if _, err := auth.ListBackends(context.Background()); err != nil {
		t.Fatalf("expected success with credentials: %v", err)
	}
}

func TestBearerToken(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"code":200,"data":[]}`))
	}))
	t.Cleanup(srv.Close)
	c, err := gateway.NewHTTPClient(srv.URL, gateway.Credentials{Token: "jwt-token", Username: "ignored"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListBackends(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got != "Bearer jwt-token" {
		t.Fatalf("Authorization = %q", got)
	}
}
