// Package trino is a minimal client for the Trino coordinator HTTP API: the
// OpenMetrics /metrics endpoint (query counts) and /v1/info (health).
package trino

import (
	"bufio"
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

// DefaultUser is sent as X-Trino-User when no credentials are configured.
// Trino requires a user even on unsecured deployments.
const DefaultUser = "trino-maintenance-operator"

// ErrUnavailable denotes an unreachable coordinator, not a malformed scrape or denied credentials.
var ErrUnavailable = errors.New("coordinator unavailable")

// Coordinator identifies one registered endpoint.
type Coordinator struct {
	URL string
}

// QueryStats are the query counters relevant for draining.
type QueryStats struct {
	Running int64
	Queued  int64
	// Unfinished includes planning, dispatching and finishing queries that
	// neither gauge counts. Submitted and completed are process-lifetime totals.
	Unfinished int64
}

func (s QueryStats) Idle() bool { return s.Running == 0 && s.Queued == 0 && s.Unfinished == 0 }

// Info is the subset of GET /v1/info the operator uses.
type Info struct {
	NodeVersion struct {
		Version string `json:"version"`
	} `json:"nodeVersion"`
	Environment string `json:"environment"`
	Coordinator bool   `json:"coordinator"`
	Starting    bool   `json:"starting"`
	Uptime      string `json:"uptime"`
}

// Client is the subset of the coordinator API the operator needs.
type Client interface {
	// QueryStats reads running/queued query counts from /metrics.
	QueryStats(ctx context.Context, c Coordinator) (QueryStats, error)
	// Info reads /v1/info. A coordinator is healthy when Info succeeds,
	// Coordinator is true and Starting is false.
	Info(ctx context.Context, c Coordinator) (Info, error)
}

// HTTPClient talks to coordinators over HTTP.
type HTTPClient struct {
	http  *http.Client
	creds credentials.Source
}

// NewHTTPClient uses one shared identity for the operator's trusted coordinators.
func NewHTTPClient(hc *http.Client, credentialsDir string, registry credentials.CoordinatorRegistry) (*HTTPClient, error) {
	creds, err := credentials.Coordinator(credentialsDir, registry)
	if err != nil {
		return nil, err
	}
	return &HTTPClient{http: credentials.HTTPClient(hc), creds: creds}, nil
}

func (h *HTTPClient) QueryStats(ctx context.Context, c Coordinator) (QueryStats, error) {
	body, err := h.get(ctx, c, "/metrics", "application/openmetrics-text, text/plain")
	if err != nil {
		return QueryStats{}, err
	}
	defer func() { _ = body.Close() }()
	return ParseQueryStats(body)
}

func (h *HTTPClient) Info(ctx context.Context, c Coordinator) (Info, error) {
	body, err := h.get(ctx, c, "/v1/info", "application/json")
	if err != nil {
		return Info{}, err
	}
	defer func() { _ = body.Close() }()
	var wire struct {
		Info
		Starting *bool `json:"starting"`
	}
	if err := json.NewDecoder(body).Decode(&wire); err != nil {
		return Info{}, errors.New("invalid coordinator /v1/info response")
	}
	if wire.Starting == nil {
		return Info{}, fmt.Errorf("coordinator %s did not report startup state", c.URL)
	}
	wire.Info.Starting = *wire.Starting
	return wire.Info, nil
}

// Some ingress routes match Host (HTTP/2 :authority) literally. Keep the
// validated URL intact for dialing and TLS, including any non-default port.
func coordinatorAuthority(u *url.URL) string {
	port := u.Port()
	if (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
		return strings.TrimSuffix(u.Host, ":"+port)
	}
	return u.Host
}

func (h *HTTPClient) get(ctx context.Context, c Coordinator, path, accept string) (io.ReadCloser, error) {
	req, err := h.creds.Request(ctx, http.MethodGet, c.URL, path, nil)
	if err != nil {
		return nil, err
	}
	req.Host = coordinatorAuthority(req.URL)
	req.Header.Set("Accept", accept)
	if req.Header.Get("Authorization") == "" {
		req.Header.Set("X-Trino-User", DefaultUser)
	}
	resp, err := h.http.Do(req)
	if err != nil {
		var network *net.OpError
		if errors.As(err, &network) || errors.Is(err, context.DeadlineExceeded) {
			return nil, ErrUnavailable
		}
		return nil, fmt.Errorf("coordinator %s HTTP request failed", path)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		_ = resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return nil, fmt.Errorf("%w: HTTP %d", ErrUnavailable, resp.StatusCode)
		}
		return nil, fmt.Errorf("coordinator %s returned HTTP %d", path, resp.StatusCode)
	}
	return resp.Body, nil
}

// ParseQueryStats extracts QueryManager gauges and submitted/completed totals from an
// OpenMetrics / Prometheus text exposition.
func ParseQueryStats(r io.Reader) (QueryStats, error) {
	var stats QueryStats
	var submitted, completed int64
	want := map[string]*int64{
		"RunningQueries": &stats.Running, "QueuedQueries": &stats.Queued,
		"SubmittedQueries": &submitted, "CompletedQueries": &completed,
	}
	seen := map[string]bool{}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4<<20)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		end := strings.IndexAny(line, "{ \t")
		if end < 0 {
			continue
		}
		_, name, ok := strings.Cut(line[:end], "_QueryManager_")
		dst := want[name]
		if !ok || dst == nil {
			continue
		}
		if seen[name] {
			return QueryStats{}, fmt.Errorf("ambiguous QueryManager metric %s", name)
		}
		rest := line[end:]
		if rest[0] == '{' {
			_, rest, ok = strings.Cut(rest, "}")
		}
		fields := strings.Fields(rest)
		if !ok || len(fields) == 0 {
			return QueryStats{}, fmt.Errorf("invalid sample for %s", name)
		}
		// Airlift emits gauges as doubles (possibly in scientific notation)
		// and lifetime counters as exact decimal longs. Never round a counter.
		n, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			f, ferr := strconv.ParseFloat(fields[0], 64)
			if ferr != nil || !(f >= 0 && f < 1<<53) || float64(int64(f)) != f {
				return QueryStats{}, fmt.Errorf("invalid query count for %s", name)
			}
			n = int64(f)
		}
		if n < 0 {
			return QueryStats{}, fmt.Errorf("negative query count for %s", name)
		}
		*dst, seen[name] = n, true
	}
	if err := scanner.Err(); err != nil {
		return QueryStats{}, errors.New("could not read coordinator metrics")
	}
	for name := range want {
		if !seen[name] {
			return QueryStats{}, fmt.Errorf("missing QueryManager metric %s", name)
		}
	}
	if completed > submitted {
		return QueryStats{}, fmt.Errorf("inconsistent query totals: %d completed, %d submitted", completed, submitted)
	}
	stats.Unfinished = submitted - completed
	return stats, nil
}
