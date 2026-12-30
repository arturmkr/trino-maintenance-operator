package trino_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/arturmkr/trino-maintenance-operator/internal/fakes"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
	"github.com/arturmkr/trino-maintenance-operator/test/volumetest"
)

func TestParseQueryStats(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    trino.QueryStats
		wantErr bool
	}{
		{
			name: "trino exposition",
			input: `# TYPE trino_execution_name_QueryManager_RunningQueries gauge
trino_execution_name_QueryManager_RunningQueries 5.0
# TYPE trino_execution_name_QueryManager_QueuedQueries gauge
trino_execution_name_QueryManager_QueuedQueries 2.0
trino_execution_name_QueryManager_SubmittedQueries 27
trino_execution_name_QueryManager_CompletedQueries 20
# EOF
`,
			want: trino.QueryStats{Running: 5, Queued: 2, Unfinished: 7},
		},
		{
			name: "different package prefix and labels",
			input: `com_starburst_execution_name_QueryManager_RunningQueries{instance="c1"} 1 1700000000
com_starburst_execution_name_QueryManager_QueuedQueries{instance="c1"} 0 1700000000
com_starburst_execution_name_QueryManager_SubmittedQueries{instance="c1"} 9
com_starburst_execution_name_QueryManager_CompletedQueries{instance="c1"} 7
`,
			want: trino.QueryStats{Running: 1, Queued: 0, Unfinished: 2},
		},
		{
			name: "unrelated metrics are ignored",
			input: `io_airlift_http_client_type_HttpClient_name_ForDiscoveryClient_CurrentResponseProcessTime_Min NaN
trino_execution_name_QueryManager_RunningQueries 0.0
trino_execution_name_QueryManager_QueuedQueries 0.0
trino_execution_name_QueryManager_SubmittedQueries 9007199254740993
trino_execution_name_QueryManager_CompletedQueries 9007199254740993
trino_execution_name_QueryManager_RunningQueries_OneMinute_Rate 0.3
`,
			want: trino.QueryStats{},
		},
		{
			name: "one unfinished query beyond float64 integer precision",
			input: `trino_QueryManager_RunningQueries 0.0
trino_QueryManager_QueuedQueries 0e0
trino_QueryManager_SubmittedQueries 9007199254740993
trino_QueryManager_CompletedQueries 9007199254740992
`,
			want: trino.QueryStats{Unfinished: 1},
		},
		{
			name:    "zero gauges alone are not sufficient",
			input:   "trino_execution_name_QueryManager_RunningQueries 0\ntrino_execution_name_QueryManager_QueuedQueries 0\n",
			wantErr: true,
		},
		{
			name:    "missing queued metric",
			input:   "trino_execution_name_QueryManager_RunningQueries 0.0\n",
			wantErr: true,
		},
		{
			name:    "empty body",
			input:   "",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := trino.ParseQueryStats(strings.NewReader(tt.input))
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestRejectAmbiguousIdleMetrics(t *testing.T) {
	const idle = `trino_QueryManager_RunningQueries 0
trino_QueryManager_QueuedQueries 0
trino_QueryManager_SubmittedQueries 10
trino_QueryManager_CompletedQueries 10
`
	for line := range strings.SplitSeq(strings.TrimSpace(idle), "\n") {
		name, _, _ := strings.Cut(line, " ")
		t.Run(name, func(t *testing.T) {
			_, err := trino.ParseQueryStats(strings.NewReader(strings.Replace(idle, line, "", 1)))
			require.ErrorContains(t, err, "missing")
			_, err = trino.ParseQueryStats(strings.NewReader(idle + line + "\n"))
			require.ErrorContains(t, err, "ambiguous")
		})
	}
	for _, value := range []string{"NaN", "+Inf", "-Inf", "-1", "0.5", "9223372036854775808"} {
		t.Run(value, func(t *testing.T) {
			input := strings.Replace(idle, "RunningQueries 0", "RunningQueries "+value, 1)
			_, err := trino.ParseQueryStats(strings.NewReader(input))
			require.Error(t, err)
		})
	}
	_, err := trino.ParseQueryStats(strings.NewReader(strings.Replace(idle, "CompletedQueries 10", "CompletedQueries 11", 1)))
	require.ErrorContains(t, err, "inconsistent")
}

func TestHTTPClient_AgainstFakeCoordinator(t *testing.T) {
	fc := fakes.NewCoordinator("482")
	fc.SetQueries(3, 1)
	srv := httptest.NewServer(fc)
	t.Cleanup(srv.Close)
	c, err := trino.NewHTTPClient(nil, "", nil)
	require.NoError(t, err)
	coord := trino.Coordinator{URL: srv.URL + "/"}
	ctx := context.Background()

	stats, err := c.QueryStats(ctx, coord)
	if err != nil {
		t.Fatal(err)
	}
	if stats != (trino.QueryStats{Running: 3, Queued: 1, Unfinished: 4}) || stats.Idle() {
		t.Fatalf("stats = %+v", stats)
	}

	info, err := c.Info(ctx, coord)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Coordinator || info.Starting || info.NodeVersion.Version != "482" {
		t.Fatalf("info = %+v", info)
	}

	fc.SetStarting(true)
	if info, err = c.Info(ctx, coord); err != nil || !info.Starting {
		t.Fatalf("expected starting coordinator, info=%+v err=%v", info, err)
	}

	fc.SetDown(true)
	if _, err := c.QueryStats(ctx, coord); !errors.Is(err, trino.ErrUnavailable) {
		t.Fatalf("expected unavailable coordinator: %v", err)
	}
	if _, err := c.Info(ctx, coord); err == nil {
		t.Fatal("expected error when coordinator is down")
	}
}

func TestReadableBadMetricsAreNotAnOutage(t *testing.T) {
	for _, code := range []int{http.StatusOK, http.StatusUnauthorized, http.StatusNotFound} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
		}))
		c, err := trino.NewHTTPClient(nil, "", nil)
		require.NoError(t, err)
		_, err = c.QueryStats(t.Context(), trino.Coordinator{URL: srv.URL})
		srv.Close()
		if err == nil || errors.Is(err, trino.ErrUnavailable) {
			t.Fatalf("HTTP %d with no metrics must not authorize checkpoint recovery: %v", code, err)
		}
	}
}

func registry(t *testing.T, url string) *gateway.HTTPClient {
	t.Helper()
	srv := httptest.NewTLSServer(fakes.NewGateway(gateway.Backend{Name: "test", ProxyTo: url}))
	t.Cleanup(srv.Close)
	gw, err := gateway.NewHTTPClient(srv.URL, "", gateway.WithHTTPClient(srv.Client()))
	require.NoError(t, err)
	return gw
}

func TestHTTPClient_Auth(t *testing.T) {
	var user, pass, trinoUser string
	var hasBasic bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, hasBasic = r.BasicAuth()
		trinoUser = r.Header.Get("X-Trino-User")
		_, _ = w.Write([]byte("trino_execution_name_QueryManager_RunningQueries 0\ntrino_execution_name_QueryManager_QueuedQueries 0\n" +
			"trino_execution_name_QueryManager_SubmittedQueries 1\ntrino_execution_name_QueryManager_CompletedQueries 1\n"))
	}))
	t.Cleanup(srv.Close)
	c, err := trino.NewHTTPClient(srv.Client(), "", nil)
	require.NoError(t, err)

	if _, err := c.QueryStats(context.Background(), trino.Coordinator{URL: srv.URL}); err != nil {
		t.Fatal(err)
	}
	if hasBasic || trinoUser != trino.DefaultUser {
		t.Fatalf("without credentials: basic=%v X-Trino-User=%q", hasBasic, trinoUser)
	}

	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"username": "ops", "password": "pw"})
	c, err = trino.NewHTTPClient(srv.Client(), dir, registry(t, srv.URL))
	require.NoError(t, err)
	if _, err := c.QueryStats(context.Background(), trino.Coordinator{URL: srv.URL}); err != nil {
		t.Fatal(err)
	}
	if !hasBasic || user != "ops" || pass != "pw" || trinoUser != "ops" {
		t.Fatal("wrong coordinator identity")
	}
}

func TestCoordinatorTrustBoundary(t *testing.T) {
	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"username": "ops", "password": "private-password"})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			http.Redirect(w, r, "/unexpected", http.StatusTemporaryRedirect)
		case "/v1/info":
			http.Error(w, "private-password", http.StatusUnauthorized)
		default:
			t.Error("unexpected request outside trusted endpoint")
		}
	}))
	defer srv.Close()
	_, err := trino.NewHTTPClient(nil, dir, nil)
	require.Error(t, err)
	insecure, err := gateway.NewHTTPClient("http://insecure", "")
	require.NoError(t, err)
	_, err = trino.NewHTTPClient(nil, dir, insecure)
	require.ErrorContains(t, err, "HTTPS Gateway")
	gw := registry(t, srv.URL)
	untrusted, err := trino.NewHTTPClient(nil, dir, gw)
	require.NoError(t, err)
	_, err = untrusted.Info(t.Context(), trino.Coordinator{URL: srv.URL})
	require.Error(t, err, "untrusted TLS certificate")
	require.NotErrorIs(t, err, trino.ErrUnavailable)
	c, err := trino.NewHTTPClient(srv.Client(), dir, gw)
	require.NoError(t, err)
	for _, base := range []string{srv.URL + "/other", srv.URL + "?q=1", "https://other.example", "http://insecure"} {
		_, err = c.Info(t.Context(), trino.Coordinator{URL: base})
		require.ErrorContains(t, err, "untrusted")
		require.NotErrorIs(t, err, trino.ErrUnavailable)
	}
	_, err = c.Info(t.Context(), trino.Coordinator{URL: srv.URL})
	require.ErrorContains(t, err, "401")
	require.NotContains(t, err.Error(), "private-password")
	_, err = c.QueryStats(t.Context(), trino.Coordinator{URL: srv.URL})
	require.ErrorContains(t, err, "307")
}
