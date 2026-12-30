package credentials_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/arturmkr/trino-maintenance-operator/internal/credentials"
	"github.com/arturmkr/trino-maintenance-operator/test/volumetest"
)

const endpoint = "https://trusted.example"

type testRegistry struct{}

func (testRegistry) Secure() bool { return true }

func (testRegistry) ResolveCoordinator(context.Context, string) (string, error) {
	return endpoint, nil
}

func TestInvalidProjection(t *testing.T) {
	for name, data := range map[string]map[string]string{
		"missing volume": nil,
		"no keys":        {},
		"username only":  {"username": "private"},
		"password only":  {"password": "private"},
		"empty password": {"username": "private", "password": ""},
		"malformed user": {"username": "a:b", "password": "private"},
		"newline":        {"username": "private", "password": "abc\n"},
		"mixed":          {"username": "private", "password": "abc", "token": "token"},
		"empty token":    {"token": ""},
		"token spaces":   {"token": "private token"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if data != nil {
				volumetest.Project(t, dir, data)
			}
			_, err := credentials.Gateway(dir, endpoint, "")
			require.Error(t, err)
			require.NotContains(t, err.Error(), "private")
			_, err = credentials.Coordinator(dir, testRegistry{})
			require.Error(t, err)
		})
	}
	dir := t.TempDir()
	volumetest.Project(t, dir, map[string]string{"token": "valid-token"})
	_, err := credentials.Coordinator(dir, testRegistry{})
	require.Error(t, err)
}

func TestRotationPinsOneGeneration(t *testing.T) {
	dir := t.TempDir()
	project := func(value string) {
		volumetest.Project(t, dir, map[string]string{"username": value, "password": value})
	}
	project("first")
	source, err := credentials.Coordinator(dir, testRegistry{})
	require.NoError(t, err)
	ctx := t.Context()
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 500 {
			req, err := source.Request(ctx, http.MethodGet, endpoint, "/metrics", nil)
			if err != nil {
				t.Error(err)
				return
			}
			u, p, ok := req.BasicAuth()
			if !ok || u != p {
				t.Error("mixed credential generations")
				return
			}
		}
	})
	for range 40 {
		project("second")
		project("first")
	}
	wg.Wait()
	require.NoError(t, os.Rename(filepath.Join(dir, "..data"), filepath.Join(dir, "..old")))
	req, err := source.Request(ctx, http.MethodGet, endpoint, "/metrics", nil)
	require.Error(t, err)
	require.Nil(t, req)
	project("recovered")
	req, err = source.Request(ctx, http.MethodGet, endpoint, "/metrics", nil)
	require.NoError(t, err)
	require.Equal(t, "recovered", req.Header.Get("X-Trino-User"))
}
