package cluster

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadInvalidYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(path, []byte("instanceSecret: only\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadFile(path); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestLoadSampleCluster(t *testing.T) {
	cfg, abs, err := LoadFile(filepath.Join("..", "..", "..", "..", "cluster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if abs == "" || cfg.DefaultLeader == "" || len(cfg.Nodes) == 0 {
		t.Fatalf("unexpected cluster: %+v", cfg)
	}
	view := ToView(cfg, abs)
	if len(view.Nodes) != len(cfg.Nodes) {
		t.Fatalf("view nodes %d", len(view.Nodes))
	}
}
