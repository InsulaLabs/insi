package envcfg

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
)

const DefaultAddr = "127.0.0.1:4173"

type Config struct {
	InsidBin string
	InsicBin string
	Addr     string
	DataDir  string
}

func Load() (*Config, error) {
	insid := strings.TrimSpace(os.Getenv("INSID_BIN"))
	insic := strings.TrimSpace(os.Getenv("INSIC_BIN"))
	if insid == "" {
		return nil, fmt.Errorf("INSID_BIN is required")
	}
	if insic == "" {
		return nil, fmt.Errorf("INSIC_BIN is required")
	}

	insidAbs, err := resolveBin(insid, "INSID_BIN")
	if err != nil {
		return nil, err
	}
	insicAbs, err := resolveBin(insic, "INSIC_BIN")
	if err != nil {
		return nil, err
	}

	addr := strings.TrimSpace(os.Getenv("INSIW_ADDR"))
	if addr == "" {
		addr = DefaultAddr
	}
	if err := requireLoopback(addr); err != nil {
		return nil, err
	}

	dataDir := strings.TrimSpace(os.Getenv("INSIW_DATA"))
	if dataDir == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("resolve working directory: %w", err)
		}
		dataDir = cwd
	}
	dataAbs, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("INSIW_DATA: %w", err)
	}
	if err := os.MkdirAll(dataAbs, 0o755); err != nil {
		return nil, fmt.Errorf("create INSIW_DATA: %w", err)
	}

	return &Config{
		InsidBin: insidAbs,
		InsicBin: insicAbs,
		Addr:     addr,
		DataDir:  dataAbs,
	}, nil
}

func resolveBin(path, envName string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("%s: %w", envName, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", fmt.Errorf("%s %s: %w", envName, abs, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("%s %s is a directory", envName, abs)
	}
	if info.Mode()&0o111 == 0 {
		return "", fmt.Errorf("%s %s is not executable", envName, abs)
	}
	return abs, nil
}

func requireLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("INSIW_ADDR %q: %w", addr, err)
	}
	if host == "" {
		return fmt.Errorf("INSIW_ADDR must bind to a loopback host")
	}
	ip := net.ParseIP(host)
	if ip == nil {
		if host != "localhost" {
			return fmt.Errorf("INSIW_ADDR must bind to localhost")
		}
		return nil
	}
	if !ip.IsLoopback() {
		return fmt.Errorf("INSIW_ADDR must bind to a loopback address")
	}
	return nil
}
