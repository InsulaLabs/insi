package keys

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

type Record struct {
	Name      string    `json:"name"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"createdAt"`
}

type File struct {
	Keys []Record `json:"keys"`
}

type Public struct {
	Name      string    `json:"name"`
	Masked    string    `json:"masked"`
	CreatedAt time.Time `json:"createdAt"`
}

type Store struct {
	path string
	mu   sync.Mutex
}

func NewStore(dataDir string) *Store {
	return &Store{path: filepath.Join(dataDir, "keys.json")}
}

func (s *Store) Path() string {
	return s.path
}

func (s *Store) Load() (File, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadLocked()
}

func (s *Store) loadLocked() (File, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return File{Keys: []Record{}}, nil
		}
		return File{}, err
	}
	var file File
	if err := json.Unmarshal(data, &file); err != nil {
		return File{}, err
	}
	if file.Keys == nil {
		file.Keys = []Record{}
	}
	return file, nil
}

func (s *Store) saveLocked(file File) error {
	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *Store) ListPublic() ([]Public, error) {
	file, err := s.Load()
	if err != nil {
		return nil, err
	}
	out := make([]Public, 0, len(file.Keys))
	for _, rec := range file.Keys {
		out = append(out, Public{
			Name:      rec.Name,
			Masked:    Mask(rec.Key),
			CreatedAt: rec.CreatedAt,
		})
	}
	return out, nil
}

func (s *Store) Get(name string) (Record, error) {
	file, err := s.Load()
	if err != nil {
		return Record{}, err
	}
	for _, rec := range file.Keys {
		if rec.Name == name {
			return rec, nil
		}
	}
	return Record{}, fmt.Errorf("key %q not found", name)
}

func (s *Store) Add(name, key string) error {
	name = strings.TrimSpace(name)
	key = strings.TrimSpace(key)
	if name == "" || key == "" {
		return fmt.Errorf("name and key are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := s.loadLocked()
	if err != nil {
		return err
	}
	for _, rec := range file.Keys {
		if rec.Name == name {
			return fmt.Errorf("key name %q already exists", name)
		}
	}
	file.Keys = append(file.Keys, Record{
		Name:      name,
		Key:       key,
		CreatedAt: time.Now().UTC(),
	})
	return s.saveLocked(file)
}

func (s *Store) Delete(name string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := s.loadLocked()
	if err != nil {
		return Record{}, err
	}
	next := make([]Record, 0, len(file.Keys))
	var found Record
	ok := false
	for _, rec := range file.Keys {
		if rec.Name == name {
			found = rec
			ok = true
			continue
		}
		next = append(next, rec)
	}
	if !ok {
		return Record{}, fmt.Errorf("key %q not found", name)
	}
	file.Keys = next
	if err := s.saveLocked(file); err != nil {
		return Record{}, err
	}
	return found, nil
}

func Mask(key string) string {
	if len(key) <= 8 {
		return "********"
	}
	return key[:4] + "…" + key[len(key)-4:]
}

var ansiRE = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func StripANSI(s string) string {
	return ansiRE.ReplaceAllString(s, "")
}

func ParseCreatedKey(stdout string) (name, key string, err error) {
	clean := StripANSI(stdout)
	for _, line := range strings.Split(clean, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "API Key Name:"):
			name = strings.TrimSpace(strings.TrimPrefix(line, "API Key Name:"))
		case strings.HasPrefix(line, "API Key:"):
			key = strings.TrimSpace(strings.TrimPrefix(line, "API Key:"))
		}
	}
	if key == "" {
		return "", "", fmt.Errorf("could not parse API key from insic output")
	}
	return name, key, nil
}
