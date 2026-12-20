package cluster

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/InsulaLabs/insi/pkg/config"
)

type Session struct {
	ConfigPath string `json:"configPath"`
}

type NodeView struct {
	ID             string `json:"id"`
	PublicBinding  string `json:"publicBinding"`
	PrivateBinding string `json:"privateBinding"`
	RaftBinding    string `json:"raftBinding"`
	ClientDomain   string `json:"clientDomain"`
}

type View struct {
	ConfigPath       string     `json:"configPath"`
	ConfigDir        string     `json:"configDir"`
	DefaultLeader    string     `json:"defaultLeader"`
	InsiHome         string     `json:"insiHome"`
	ClientSkipVerify bool       `json:"clientSkipVerify"`
	ServerMustUseTLS bool       `json:"serverMustUseTLS"`
	Nodes            []NodeView `json:"nodes"`
}

type Store struct {
	dataDir string
}

func NewStore(dataDir string) *Store {
	return &Store{dataDir: dataDir}
}

func (s *Store) sessionPath() string {
	return filepath.Join(s.dataDir, "session.json")
}

func (s *Store) uploadedPath() string {
	return filepath.Join(s.dataDir, "uploaded-cluster.yaml")
}

func LoadFile(path string) (*config.Cluster, string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, "", fmt.Errorf("resolve config path: %w", err)
	}
	cfg, err := config.LoadConfig(abs)
	if err != nil {
		return nil, "", err
	}
	return cfg, abs, nil
}

func (s *Store) SaveUpload(raw []byte) (string, error) {
	path := s.uploadedPath()
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return "", err
	}
	return path, nil
}

func (s *Store) Persist(configPath string) error {
	data, err := json.MarshalIndent(Session{ConfigPath: configPath}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.sessionPath(), data, 0o600)
}

func (s *Store) Restore() (string, error) {
	data, err := os.ReadFile(s.sessionPath())
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	var sess Session
	if err := json.Unmarshal(data, &sess); err != nil {
		return "", err
	}
	return sess.ConfigPath, nil
}

func (s *Store) Clear() error {
	err := os.Remove(s.sessionPath())
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func ToView(cfg *config.Cluster, configPath string) View {
	ids := make([]string, 0, len(cfg.Nodes))
	for id := range cfg.Nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	nodes := make([]NodeView, 0, len(ids))
	for _, id := range ids {
		n := cfg.Nodes[id]
		nodes = append(nodes, NodeView{
			ID:             id,
			PublicBinding:  n.PublicBinding,
			PrivateBinding: n.PrivateBinding,
			RaftBinding:    n.RaftBinding,
			ClientDomain:   n.ClientDomain,
		})
	}
	return View{
		ConfigPath:       configPath,
		ConfigDir:        filepath.Dir(configPath),
		DefaultLeader:    cfg.DefaultLeader,
		InsiHome:         cfg.InsidHome,
		ClientSkipVerify: cfg.ClientSkipVerify,
		ServerMustUseTLS: cfg.ServerMustUseTLS,
		Nodes:            nodes,
	}
}
