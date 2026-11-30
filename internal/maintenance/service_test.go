package maintenance

import (
	"context"
	"errors"
	"slices"
	"testing"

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
