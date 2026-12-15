package config_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
)

func rulesYAML(rate int) []byte {
	return fmt.Appendf(nil, `
domain: api
rules:
  - name: per-user
    descriptors: {user_id: "*"}
    algorithm: gcra
    rate: %d
    period: 1m
`, rate)
}

func watchedStore(t *testing.T) (*config.Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rules.yaml")
	require.NoError(t, os.WriteFile(path, rulesYAML(10), 0o600))

	store, err := config.NewStore(path)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- store.Watch(t.Context()) }()
	t.Cleanup(func() { require.NoError(t, <-done) })
	time.Sleep(50 * time.Millisecond)
	return store, path
}

func currentRate(s *config.Store) int64 {
	return s.Current().Rules[0].Rate
}

func TestStore_ReloadsOnWrite(t *testing.T) {
	store, path := watchedStore(t)
	require.Equal(t, int64(10), currentRate(store))

	require.NoError(t, os.WriteFile(path, rulesYAML(20), 0o600))

	require.Eventually(t, func() bool { return currentRate(store) == 20 }, 2*time.Second, 20*time.Millisecond)
}

func TestStore_ReloadsOnAtomicReplace(t *testing.T) {
	store, path := watchedStore(t)

	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, rulesYAML(30), 0o600))
	require.NoError(t, os.Rename(tmp, path))

	require.Eventually(t, func() bool { return currentRate(store) == 30 }, 2*time.Second, 20*time.Millisecond)
}

func TestStore_KeepsPreviousConfigOnInvalidReload(t *testing.T) {
	store, path := watchedStore(t)

	require.NoError(t, os.WriteFile(path, []byte("domain: api\nrules: []\n"), 0o600))
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, int64(10), currentRate(store))

	require.NoError(t, os.WriteFile(path, rulesYAML(40), 0o600))
	require.Eventually(t, func() bool { return currentRate(store) == 40 }, 2*time.Second, 20*time.Millisecond)
}

func TestNewStore_FailsOnInvalidFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	require.NoError(t, os.WriteFile(path, []byte("domain: api\n"), 0o600))

	_, err := config.NewStore(path)
	require.Error(t, err)

	_, err = config.NewStore(filepath.Join(t.TempDir(), "missing.yaml"))
	require.Error(t, err)
}
