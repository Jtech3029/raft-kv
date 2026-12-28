package raft

import (
	"os"
	"path/filepath"
	"sync"
)

// FileStorage keeps the state in one file. Save replaces the file
// atomically and syncs it to disk, so a crash at any point leaves either
// the old state or the new one, never a mix.
type FileStorage struct {
	path string
}

func NewFileStorage(path string) *FileStorage {
	return &FileStorage{path: path}
}

func (s *FileStorage) Save(state []byte) error {
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(state); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	// Sync the directory too, so the rename itself survives a crash.
	dir, err := os.Open(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (s *FileStorage) Load() ([]byte, error) {
	state, err := os.ReadFile(s.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	return state, err
}

// MemoryStorage keeps the state in memory. It survives a Raft server being
// killed and re-made in the same process, but not the process: use it for
// tests.
type MemoryStorage struct {
	mu    sync.Mutex
	state []byte
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{}
}

func (s *MemoryStorage) Save(state []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = append([]byte(nil), state...)
	return nil
}

func (s *MemoryStorage) Load() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.state...), nil
}
