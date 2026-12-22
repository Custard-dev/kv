package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

var (
	errNotFound  = errors.New("key not found")
	errStoreFull = errors.New("store capacity reached")
)

type entry struct {
	value     string
	expiresAt time.Time
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

type item struct {
	Key       string     `json:"key"`
	Value     string     `json:"value"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

type store struct {
	mu      sync.RWMutex
	items   map[string]entry
	maxKeys int
	now     func() time.Time
}

func newStore(maxKeys int, now func() time.Time) *store {
	if now == nil {
		now = time.Now
	}
	return &store{
		items:   make(map[string]entry),
		maxKeys: maxKeys,
		now:     now,
	}
}

func (s *store) Get(key string) (item, error) {
	now := s.now()

	s.mu.RLock()
	e, ok := s.items[key]
	s.mu.RUnlock()
	if !ok {
		return item{}, errNotFound
	}
	if e.expired(now) {
		s.mu.Lock()
		if cur, exists := s.items[key]; exists && cur.expired(now) {
			delete(s.items, key)
		}
		s.mu.Unlock()
		return item{}, errNotFound
	}

	return toItem(key, e), nil
}

func (s *store) Set(key, value string, ttl time.Duration) (item, bool, error) {
	now := s.now()

	s.mu.Lock()
	defer s.mu.Unlock()

	_, existed := s.items[key]
	if existed && s.items[key].expired(now) {
		existed = false
	}

	if !existed && s.maxKeys > 0 && len(s.items) >= s.maxKeys {
		s.purgeExpiredLocked(now)
		if len(s.items) >= s.maxKeys {
			return item{}, false, errStoreFull
		}
	}

	var exp time.Time
	if ttl > 0 {
		exp = now.Add(ttl)
	}
	e := entry{value: value, expiresAt: exp}
	s.items[key] = e

	return toItem(key, e), !existed, nil
}

func (s *store) Delete(key string) error {
	now := s.now()

	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.items[key]
	if !ok {
		return errNotFound
	}
	delete(s.items, key)
	if e.expired(now) {
		return errNotFound
	}
	return nil
}

func (s *store) Keys(prefix string) []string {
	now := s.now()

	s.mu.RLock()
	keys := make([]string, 0)
	for k, e := range s.items {
		if e.expired(now) {
			continue
		}
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		keys = append(keys, k)
	}
	s.mu.RUnlock()

	slices.Sort(keys)
	return keys
}

func (s *store) Len() int {
	now := s.now()

	s.mu.RLock()
	defer s.mu.RUnlock()

	n := 0
	for _, e := range s.items {
		if !e.expired(now) {
			n++
		}
	}
	return n
}

func (s *store) PurgeExpired() int {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.purgeExpiredLocked(now)
}

func (s *store) purgeExpiredLocked(now time.Time) int {
	removed := 0
	for k, e := range s.items {
		if e.expired(now) {
			delete(s.items, k)
			removed++
		}
	}
	return removed
}

type snapshotEntry struct {
	Value     string    `json:"value"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

func (s *store) Load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}

	var raw map[string]snapshotEntry
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	now := s.now()
	loaded := make(map[string]entry, len(raw))
	for k, se := range raw {
		e := entry{value: se.Value, expiresAt: se.ExpiresAt}
		if e.expired(now) {
			continue
		}
		loaded[k] = e
	}

	if s.maxKeys > 0 && len(loaded) > s.maxKeys {
		return errStoreFull
	}

	s.mu.Lock()
	s.items = loaded
	s.mu.Unlock()
	return nil
}

func (s *store) Save(path string) error {
	now := s.now()

	s.mu.RLock()
	snap := make(map[string]snapshotEntry, len(s.items))
	for k, e := range s.items {
		if e.expired(now) {
			continue
		}
		snap[k] = snapshotEntry{Value: e.value, ExpiresAt: e.expiresAt.UTC()}
	}
	s.mu.RUnlock()

	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), ".kv-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func toItem(key string, e entry) item {
	it := item{Key: key, Value: e.value}
	if !e.expiresAt.IsZero() {
		t := e.expiresAt.UTC()
		it.ExpiresAt = &t
	}
	return it
}
