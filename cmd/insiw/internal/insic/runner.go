package insic

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

type Request struct {
	Bin        string
	ConfigPath string
	ConfigDir  string
	Target     string
	Root       bool
	APIKey     string
	Args       []string
	Timeout    time.Duration
}

type Result struct {
	Command  []string `json:"command"`
	Stdout   string   `json:"stdout"`
	Stderr   string   `json:"stderr"`
	ExitCode int      `json:"exitCode"`
}

func BuildArgv(req Request) []string {
	argv := []string{}
	if req.ConfigPath != "" {
		argv = append(argv, "--config", req.ConfigPath)
	}
	if req.Target != "" {
		argv = append(argv, "--target", req.Target)
	}
	if req.Root {
		argv = append(argv, "--root")
	}
	argv = append(argv, req.Args...)
	return argv
}

func Run(ctx context.Context, req Request) (Result, error) {
	if req.Bin == "" {
		return Result{}, fmt.Errorf("insic binary is required")
	}
	if len(req.Args) == 0 {
		return Result{}, fmt.Errorf("insic command is required")
	}
	argv := BuildArgv(req)
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, req.Bin, argv...)
	if req.ConfigDir != "" {
		cmd.Dir = req.ConfigDir
	}
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	if !req.Root && req.APIKey != "" {
		cmd.Env = append(cmd.Env, "INSI_API_KEY="+req.APIKey)
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	result := Result{
		Command: append([]string{req.Bin}, argv...),
		Stdout:  stdout.String(),
		Stderr:  stderr.String(),
	}
	if cmd.ProcessState != nil {
		result.ExitCode = cmd.ProcessState.ExitCode()
	} else if err != nil {
		result.ExitCode = -1
	}
	if runCtx.Err() == context.DeadlineExceeded {
		return result, fmt.Errorf("insic timed out")
	}
	return result, nil
}

func Display(bin string, argv []string) string {
	parts := append([]string{bin}, argv...)
	quoted := make([]string, len(parts))
	for i, p := range parts {
		if strings.ContainsAny(p, " \t\"'") {
			quoted[i] = fmt.Sprintf("%q", p)
		} else {
			quoted[i] = p
		}
	}
	return strings.Join(quoted, " ")
}
