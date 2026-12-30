package maintenance

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
)

type stubGateway struct {
	backends []gateway.Backend
	writes   []string
	writeErr error
}

func (g *stubGateway) ListBackends(context.Context) ([]gateway.Backend, error) {
	return g.backends, nil
}
func (g *stubGateway) SetActive(_ context.Context, b gateway.Backend, active bool) error {
	action := "off:"
	if active {
		action = "on:"
	}
	g.writes = append(g.writes, action+b.Name)
	return g.writeErr
}

func TestRoutesByCoordinator(t *testing.T) {
	gw := &stubGateway{backends: []gateway.Backend{
		{Name: "one", ProxyTo: "http://one", Active: true},
		{Name: "alias", ProxyTo: "http://ONE:80/", Active: true},
		{Name: "disabled", ProxyTo: "http://one"},
		{Name: "other", ProxyTo: "http://two", Status: "UNHEALTHY"},
	}}
	ctx := t.Context()
	s := NewService(gw, nil) // discovery and deactivation must not probe other coordinators
	view, err := s.Inspect(ctx, target.URL)
	if err != nil {
		t.Fatal(err)
	}
	original := view.Receipt()
	if !slices.Equal(original, []Route{{Name: "alias", Active: true}, {Name: "disabled"}, {Name: "one", Active: true}}) {
		t.Fatalf("wrong restore state: %+v", original)
	}
	gw.backends[0].Active = false // primary OFF; another route still admits queries
	view, err = s.Inspect(ctx, target.URL)
	if err != nil {
		t.Fatal(err)
	}
	out := s.Drain(ctx, target, view, true)
	if out.Phase != api.PhaseDraining || !slices.Equal(gw.writes, []string{"off:alias"}) {
		t.Fatalf("partial Drain accepted a stale idle checkpoint: %+v %v", out, gw.writes)
	}
	gw.backends[1].ProxyTo = "http://different"
	view, err = s.Inspect(ctx, target.URL)
	if err != nil {
		t.Fatal(err)
	}
	if out := s.Resume(ctx, view, original); out.Phase != api.PhaseFailed || len(gw.writes) != 1 {
		t.Fatalf("changed route inventory accepted: %+v %v", out, gw.writes)
	}
}

type stubTrino struct {
	stats trino.QueryStats
	err   error
	info  trino.Info
}

func (t stubTrino) QueryStats(context.Context, trino.Coordinator) (trino.QueryStats, error) {
	return t.stats, t.err
}
func (t stubTrino) Info(context.Context, trino.Coordinator) (trino.Info, error) { return t.info, t.err }

var target = trino.Coordinator{URL: "http://one"}

func TestMissingCoordinator(t *testing.T) {
	s := NewService(&stubGateway{backends: []gateway.Backend{{Name: "one", ProxyTo: "http://someone-else"}}}, nil)
	if _, err := s.Inspect(t.Context(), target.URL); err == nil {
		t.Fatal("unregistered target accepted")
	}
}
func TestDrain(t *testing.T) {
	failed := errors.New("unavailable")
	for _, tc := range []struct {
		name                 string
		active, verified     bool
		stats                trino.QueryStats
		metricsErr, writeErr error
		phase                api.MaintenancePhase
		writes               int
	}{
		{name: "deactivate once, observe OFF on next reconcile", active: true, phase: api.PhaseDraining, writes: 1},
		{name: "already OFF, continue repair", phase: api.PhaseDrained},
		{name: "running", stats: trino.QueryStats{Running: 5}, phase: api.PhaseDraining},
		{name: "queued", stats: trino.QueryStats{Queued: 2}, phase: api.PhaseDraining},
		{name: "planning or finishing", stats: trino.QueryStats{Unfinished: 1}, phase: api.PhaseDraining},
		{name: "unknown is never zero", metricsErr: failed, phase: api.PhaseDraining},
		{name: "crashed rollout, previous proven drain", verified: true, metricsErr: trino.ErrUnavailable, phase: api.PhaseDrained},
		{name: "a successful but malformed scrape invalidates an old checkpoint", verified: true, metricsErr: errors.New("missing CompletedQueries"), phase: api.PhaseDraining},
		{name: "positive observation overrides old receipt", verified: true, stats: trino.QueryStats{Unfinished: 1}, phase: api.PhaseDraining},
		{name: "ambiguous write not retried blindly", active: true, writeErr: failed, phase: api.PhaseFailed, writes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &stubGateway{writeErr: tc.writeErr}
			s := NewService(g, stubTrino{stats: tc.stats, err: tc.metricsErr})
			out := s.Drain(t.Context(), target, Snapshot{Routes: []gateway.Backend{{Name: "one", Active: tc.active}}}, tc.verified)
			if out.Phase != tc.phase || len(g.writes) != tc.writes {
				t.Fatalf("got %+v, writes %v", out, g.writes)
			}
			if tc.metricsErr != nil && out.Stats != nil {
				t.Fatal("invented query counts")
			}
		})
	}
}

type metricsTransport struct {
	status int
	body   string
	err    error
}

func (m metricsTransport) RoundTrip(*http.Request) (*http.Response, error) {
	if m.err != nil {
		return nil, m.err
	}
	return &http.Response{StatusCode: m.status, Body: io.NopCloser(strings.NewReader(m.body))}, nil
}

func TestDrainWithUnavailableOrInvalidTelemetry(t *testing.T) {
	const idle = `trino_QueryManager_RunningQueries 0
trino_QueryManager_QueuedQueries 0
trino_QueryManager_SubmittedQueries 1
trino_QueryManager_CompletedQueries 1
`
	for _, tc := range []struct {
		name     string
		response metricsTransport
		canReuse bool
	}{
		{"empty", metricsTransport{status: 200}, false},
		{"missing", metricsTransport{status: 200, body: "trino_QueryManager_RunningQueries 0\n"}, false},
		{"duplicate", metricsTransport{status: 200, body: idle + idle}, false},
		{"inconsistent", metricsTransport{status: 200, body: strings.Replace(idle, "CompletedQueries 1", "CompletedQueries 2", 1)}, false},
		{"unauthorized", metricsTransport{status: 401}, false},
		{"forbidden", metricsTransport{status: 403}, false},
		{"not found", metricsTransport{status: 404}, false},
		{"rate limited", metricsTransport{status: 429}, false},
		{"internal error", metricsTransport{status: 500}, false},
		{"bad gateway", metricsTransport{status: 502}, true},
		{"unavailable", metricsTransport{status: 503}, true},
		{"gateway timeout", metricsTransport{status: 504}, true},
		{"request timeout", metricsTransport{err: context.DeadlineExceeded}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr, err := trino.NewHTTPClient(&http.Client{Transport: tc.response}, "", nil)
			require.NoError(t, err)
			s := NewService(&stubGateway{}, tr)
			off := Snapshot{Routes: []gateway.Backend{{Name: "one", ProxyTo: target.URL}}}
			for _, verified := range []bool{false, true} {
				out := s.Drain(t.Context(), target, off, verified)
				want := api.PhaseDraining
				if verified && tc.canReuse {
					want = api.PhaseDrained
				}
				require.Equal(t, want, out.Phase, "verified=%t: %s", verified, out.Message)
				require.Nil(t, out.Stats, "a failed scrape must not invent zero counts")
			}
		})
	}
}

func TestResumeRejectsChangedRoutes(t *testing.T) {
	original := []Route{{Name: "a", Active: true}, {Name: "b"}}
	for name, routes := range map[string][]gateway.Backend{
		"alias added":       {{Name: "a"}, {Name: "b"}, {Name: "c"}},
		"alias removed":     {{Name: "a"}},
		"alias replaced":    {{Name: "a"}, {Name: "c"}},
		"disabled reopened": {{Name: "a", Active: true, Status: "HEALTHY"}, {Name: "b", Active: true, Status: "HEALTHY"}},
	} {
		t.Run(name, func(t *testing.T) {
			gw := &stubGateway{}
			out := NewService(gw, nil).Resume(t.Context(), Snapshot{Routes: routes}, original)
			require.Equal(t, api.PhaseFailed, out.Phase)
			require.Empty(t, gw.writes)
		})
	}
}

func TestResumeWaitsForGateway(t *testing.T) {
	s := NewService(&stubGateway{}, stubTrino{})
	for _, tc := range []struct {
		status string
		phase  api.MaintenancePhase
	}{{"PENDING", api.PhaseResuming}, {"UNKNOWN", api.PhaseResuming}, {"HEALTHY", api.PhaseCompleted}} {
		view := Snapshot{Routes: []gateway.Backend{{Name: "one", Active: true, Status: tc.status}}}
		out := s.Resume(t.Context(), view, view.Receipt())
		if out.Phase != tc.phase {
			t.Fatalf("%s: %+v", tc.status, out)
		}
	}
}
