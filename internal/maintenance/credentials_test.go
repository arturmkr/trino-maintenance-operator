package maintenance_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/fakes"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/maintenance"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
	"github.com/arturmkr/trino-maintenance-operator/test/volumetest"
)

func TestRotationDuringMaintenance(t *testing.T) {
	ctx := t.Context()
	urls := make([]string, 0, 2)
	for range 2 {
		fake := fakes.NewCoordinator("481")
		fake.Username, fake.Password = "coordinator", "current"
		srv := httptest.NewTLSServer(fake)
		t.Cleanup(srv.Close)
		urls = append(urls, srv.URL)
	}
	gw := fakes.NewGateway(
		gateway.Backend{Name: "a", ProxyTo: urls[0], Active: true, Status: "HEALTHY"},
		gateway.Backend{Name: "b", ProxyTo: urls[1], Active: true, Status: "HEALTHY"},
	)
	gw.Username, gw.Password = "gateway", "current"
	srv := httptest.NewTLSServer(gw)
	defer srv.Close()
	gwDir, coDir := t.TempDir(), t.TempDir()
	project := func(dir, username, password string) {
		volumetest.Project(t, dir, map[string]string{"username": username, "password": password})
	}
	project(gwDir, "gateway", "current")
	project(coDir, "coordinator", "expired")
	gatewayClient, err := gateway.NewHTTPClient(srv.URL, gwDir, gateway.WithHTTPClient(srv.Client()))
	require.NoError(t, err)
	trinoClient, err := trino.NewHTTPClient(srv.Client(), coDir, urls)
	require.NoError(t, err)
	service := maintenance.NewService(gatewayClient, trinoClient)
	for _, url := range urls {
		coord := trino.Coordinator{URL: url}
		v, err := service.Inspect(ctx, url)
		require.NoError(t, err)
		original := v.Receipt()
		require.Equal(t, api.PhaseDraining, service.Drain(ctx, coord, v, false).Phase)
		v, err = service.Inspect(ctx, url)
		require.NoError(t, err)
		require.True(t, v.Offline())
		if url == urls[0] {
			// A 401 is not an outage and must invalidate even a previously verified checkpoint.
			out := service.Drain(ctx, coord, v, true)
			require.Equal(t, api.PhaseDraining, out.Phase)
			require.Contains(t, out.Message, "401")
			require.NotContains(t, out.Message, "expired")
			project(coDir, "coordinator", "current")
		}
		require.Equal(t, api.PhaseDrained, service.Drain(ctx, coord, v, false).Phase)
		project(coDir, "coordinator", "expired")
		require.ErrorContains(t, service.Healthy(ctx, coord), "401")
		project(coDir, "coordinator", "current")
		require.NoError(t, service.Healthy(ctx, coord))
		project(gwDir, "gateway", "expired")
		require.Equal(t, api.PhaseFailed, service.Resume(ctx, v, original).Phase)
		require.False(t, gw.IsActive(original[0].Name))
		project(gwDir, "gateway", "current")
		require.Equal(t, api.PhaseResuming, service.Resume(ctx, v, original).Phase)
		v, err = service.Inspect(ctx, url)
		require.NoError(t, err)
		require.Equal(t, api.PhaseCompleted, service.Resume(ctx, v, original).Phase)
	}
}
