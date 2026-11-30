// Package maintenance implements the Gateway and coordinator steps of one
// reconciliation. Kubernetes ownership and durable checkpoints live in the controller.
package maintenance

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
)

type Route struct {
	Name   string `json:"name"`
	Active bool   `json:"active"`
}

type Service struct {
	Gateway gateway.Client
	Trino   trino.Client
}

func NewService(gw gateway.Client, tr trino.Client) *Service { return &Service{gw, tr} }

type Snapshot struct {
	Routes      []gateway.Backend
	coordinator string
}

func coordinatorKey(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", fmt.Errorf("expected an HTTP(S) coordinator URL without credentials, query or fragment")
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

// A cluster is identified by its coordinator URL, not by its route names.
func (s *Service) Inspect(ctx context.Context, coordinatorURL string) (Snapshot, error) {
	bs, err := s.Gateway.ListBackends(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	endpoint, err := coordinatorKey(coordinatorURL)
	if err != nil {
		return Snapshot{}, err
	}
	view := Snapshot{coordinator: endpoint}
	for _, route := range bs {
		key, err := coordinatorKey(route.ProxyTo)
		if err != nil {
			return Snapshot{}, fmt.Errorf("invalid address on Gateway route %q: %w", route.Name, err)
		}
		if key == endpoint {
			view.Routes = append(view.Routes, route)
		}
	}
	if len(view.Routes) == 0 {
		return Snapshot{}, fmt.Errorf("no Gateway route points to coordinator %s", endpoint)
	}
	slices.SortFunc(view.Routes, func(a, b gateway.Backend) int { return strings.Compare(a.Name, b.Name) })
	return view, nil
}

func (v Snapshot) Offline() bool {
	return !slices.ContainsFunc(v.Routes, func(r gateway.Backend) bool { return r.Active })
}

func (v Snapshot) Serves(rawURL string) bool {
	key, err := coordinatorKey(rawURL)
	return err == nil && key == v.coordinator
}

func (v Snapshot) Receipt() []Route {
	routes := make([]Route, len(v.Routes))
	for i, r := range v.Routes {
		routes[i] = Route{Name: r.Name, Active: r.Active}
	}
	return routes
}

func (v Snapshot) Matches(routes []Route) bool {
	if len(routes) == 0 || len(routes) != len(v.Routes) {
		return false
	}
	for i, r := range v.Routes {
		if r.Name != routes[i].Name {
			return false
		}
	}
	return true
}

type Outcome struct {
	Phase   api.MaintenancePhase
	Message string
	Stats   *trino.QueryStats
}

func Result(phase api.MaintenancePhase, format string, args ...any) Outcome {
	return Outcome{Phase: phase, Message: fmt.Sprintf(format, args...)}
}

// Drain performs at most one Gateway write and always observes OFF on a later
// read before checking queries. verified means the same continuously OFF target
// was already proven idle before a failed rollout.
func (s *Service) Drain(ctx context.Context, c trino.Coordinator, v Snapshot, verified bool) Outcome {
	for _, r := range v.Routes {
		if !r.Active {
			continue
		}
		if err := s.Gateway.SetActive(ctx, r, false); err != nil {
			return Result(api.PhaseFailed, "deactivating route %q: %v", r.Name, err)
		}
		return Result(api.PhaseDraining, "deactivation sent for %q; waiting to observe all routes OFF", r.Name)
	}
	stats, err := s.Trino.QueryStats(ctx, c)
	if err != nil {
		if verified && errors.Is(err, trino.ErrUnavailable) {
			return Result(api.PhaseDrained, "backend remains OFF after its previously verified drain")
		}
		return Result(api.PhaseDraining, "backend is OFF; waiting for coordinator metrics: %v", err)
	}
	if stats.Idle() {
		return Outcome{api.PhaseDrained, "backend is OFF; no unfinished queries", &stats}
	}
	return Outcome{api.PhaseDraining, fmt.Sprintf("waiting for active queries: %d running, %d queued, %d unfinished", stats.Running, stats.Queued, stats.Unfinished), &stats}
}

// Healthy checks the coordinator before allowing activation. Gateway's own
// health observation is checked separately after the write, before releasing the Gateway.
func (s *Service) Healthy(ctx context.Context, c trino.Coordinator) error {
	info, err := s.Trino.Info(ctx, c)
	if err != nil {
		return err
	}
	if !info.Coordinator || info.Starting {
		return fmt.Errorf("not a ready coordinator (coordinator=%t, starting=%t)", info.Coordinator, info.Starting)
	}
	return nil
}

func (s *Service) Resume(ctx context.Context, v Snapshot, original []Route) Outcome {
	if !v.Matches(original) {
		return Result(api.PhaseFailed, "Gateway routes changed since Drain; refusing activation")
	}
	for i, r := range v.Routes {
		if !original[i].Active {
			if r.Active {
				return Result(api.PhaseFailed, "previously disabled route %q was enabled externally", r.Name)
			}
			continue
		}
		if !r.Active {
			if err := s.Gateway.SetActive(ctx, r, true); err != nil {
				return Result(api.PhaseFailed, "activating route %q: %v", r.Name, err)
			}
			return Result(api.PhaseResuming, "activation sent for %q; waiting for Gateway", r.Name)
		}
	}
	for _, r := range v.Routes {
		if r.Active && r.Status != "HEALTHY" {
			return Result(api.PhaseResuming, "waiting for Gateway health of %q (status %q)", r.Name, r.Status)
		}
	}
	return Result(api.PhaseCompleted, "coordinator is ready; original routing state restored")
}
