package config

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
)

const reloadDebounce = 100 * time.Millisecond

type Store struct {
	path    string
	current atomic.Pointer[Config]
}

func NewStore(path string) (*Store, error) {
	cfg, err := Load(path)
	if err != nil {
		return nil, err
	}
	s := &Store{path: filepath.Clean(path)}
	s.current.Store(cfg)
	return s, nil
}

func (s *Store) Current() *Config {
	return s.current.Load()
}

func (s *Store) Watch(ctx context.Context) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf(logPrefix+"create watcher: %w", err)
	}
	defer func() { _ = watcher.Close() }()

	if err := watcher.Add(filepath.Dir(s.path)); err != nil {
		return fmt.Errorf(logPrefix+"watch %s: %w", s.path, err)
	}

	var debounce <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			if filepath.Clean(event.Name) == s.path && !event.Has(fsnotify.Chmod) {
				debounce = time.After(reloadDebounce)
			}
		case err, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			slog.Error(logPrefix+"watcher error", "path", s.path, "err", err)
		case <-debounce:
			debounce = nil
			s.reload()
		}
	}
}

func (s *Store) reload() {
	cfg, err := Load(s.path)
	if err != nil {
		slog.Error(logPrefix+"reload failed, keeping previous config", "path", s.path, "err", err)
		return
	}
	s.current.Store(cfg)
	slog.Info(logPrefix+"config reloaded", "path", s.path, "domain", cfg.Domain, "rules", len(cfg.Rules))
}
