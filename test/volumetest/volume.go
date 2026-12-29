// Package volumetest simulates kubelet's atomic Secret generation switch.
package volumetest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func Project(t testing.TB, dir string, data map[string]string) {
	t.Helper()
	version, err := os.MkdirTemp(dir, "..version-")
	require.NoError(t, err)
	for name, value := range data {
		require.NoError(t, os.WriteFile(filepath.Join(version, name), []byte(value), 0600))
	}
	next := filepath.Join(dir, "..next")
	require.NoError(t, os.Symlink(filepath.Base(version), next))
	require.NoError(t, os.Rename(next, filepath.Join(dir, "..data")))
}
